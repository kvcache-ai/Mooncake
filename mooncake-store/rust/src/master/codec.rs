// Copyright 2024 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// In-process v1 field layout. Keep in sync with src/store_master_rpc.cpp.
// Decoding borrows the input only for the duration of the call.
use std::collections::HashMap;
use std::hash::Hash;

pub(super) trait Encode {
    fn encode(&self, out: &mut Vec<u8>);
}

pub(super) trait Decode: Sized {
    fn decode(input: &mut &[u8]) -> Option<Self>;
}

macro_rules! number {
    ($($ty:ty),*) => {$(
        impl Encode for $ty {
            fn encode(&self, out: &mut Vec<u8>) {
                out.extend_from_slice(&self.to_ne_bytes());
            }
        }

        impl Decode for $ty {
            fn decode(input: &mut &[u8]) -> Option<Self> {
                let (head, rest) = input.split_at_checked(std::mem::size_of::<Self>())?;
                *input = rest;
                Some(Self::from_ne_bytes(head.try_into().ok()?))
            }
        }
    )*};
}
number!(u8, u32, i32, u64, i64, f64);

impl Encode for bool {
    fn encode(&self, out: &mut Vec<u8>) {
        out.push(u8::from(*self));
    }
}

impl Decode for bool {
    fn decode(input: &mut &[u8]) -> Option<Self> {
        match u8::decode(input)? {
            0 => Some(false),
            1 => Some(true),
            _ => None,
        }
    }
}

impl<T: Encode + ?Sized> Encode for &T {
    fn encode(&self, out: &mut Vec<u8>) {
        (*self).encode(out);
    }
}

impl Encode for str {
    fn encode(&self, out: &mut Vec<u8>) {
        (self.len() as u64).encode(out);
        out.extend_from_slice(self.as_bytes());
    }
}

impl Encode for String {
    fn encode(&self, out: &mut Vec<u8>) {
        self.as_str().encode(out);
    }
}

impl Decode for String {
    fn decode(input: &mut &[u8]) -> Option<Self> {
        let n = usize::try_from(u64::decode(input)?).ok()?;
        let (head, rest) = input.split_at_checked(n)?;
        *input = rest;
        Some(std::str::from_utf8(head).ok()?.to_owned())
    }
}

impl<T: Encode> Encode for [T] {
    fn encode(&self, out: &mut Vec<u8>) {
        (self.len() as u64).encode(out);
        for item in self {
            item.encode(out);
        }
    }
}

impl<T: Encode> Encode for Vec<T> {
    fn encode(&self, out: &mut Vec<u8>) {
        self.as_slice().encode(out);
    }
}

fn count(input: &mut &[u8]) -> Option<usize> {
    let n = usize::try_from(u64::decode(input)?).ok()?;
    // Every element in a v1 collection occupies at least one byte.
    (n <= input.len()).then_some(n)
}

impl<T: Decode> Decode for Vec<T> {
    fn decode(input: &mut &[u8]) -> Option<Self> {
        (0..count(input)?).map(|_| T::decode(input)).collect()
    }
}

impl<K: Decode + Hash + Eq, V: Decode> Decode for HashMap<K, V> {
    fn decode(input: &mut &[u8]) -> Option<Self> {
        (0..count(input)?)
            .map(|_| <(K, V)>::decode(input))
            .collect()
    }
}

impl<T: Encode, U: Encode> Encode for (T, U) {
    fn encode(&self, out: &mut Vec<u8>) {
        self.0.encode(out);
        self.1.encode(out);
    }
}

impl<T: Decode, U: Decode> Decode for (T, U) {
    fn decode(input: &mut &[u8]) -> Option<Self> {
        Some((T::decode(input)?, U::decode(input)?))
    }
}

impl<T: Encode> Encode for Option<T> {
    fn encode(&self, out: &mut Vec<u8>) {
        self.is_some().encode(out);
        if let Some(value) = self {
            value.encode(out);
        }
    }
}

impl<T: Decode> Decode for Option<T> {
    fn decode(input: &mut &[u8]) -> Option<Self> {
        Some(if bool::decode(input)? {
            Some(T::decode(input)?)
        } else {
            None
        })
    }
}

impl Decode for () {
    fn decode(_: &mut &[u8]) -> Option<Self> {
        Some(())
    }
}

impl Decode for crate::StoreError {
    fn decode(input: &mut &[u8]) -> Option<Self> {
        Some(Self::OperationFailed(i32::decode(input)?))
    }
}

impl<T: Decode, E: Decode> Decode for Result<T, E> {
    fn decode(input: &mut &[u8]) -> Option<Self> {
        Some(if bool::decode(input)? {
            Ok(T::decode(input)?)
        } else {
            Err(E::decode(input)?)
        })
    }
}
