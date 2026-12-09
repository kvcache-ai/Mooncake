# Copyright 2026 KVCache.AI
#
# Licensed under the Apache License, Version 2.0 (the "License"); you may not
# use this file except in compliance with the License. You may obtain a copy of
# the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
# WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
# License for the specific language governing permissions and limitations under
# the License.

if(TENT_WITH_BAREX)
  add_library(tent_xport_barex STATIC barex_transport.cpp)
  target_compile_definitions(tent_xport_barex PRIVATE CMAKE_INCLUDE=1)
  target_link_libraries(tent_xport_barex PUBLIC tent_common ${BAREX_LIBRARY})
  if(USE_CUDA)
    target_link_libraries(tent_xport_barex PUBLIC CUDA::cuda_driver)
  endif()
endif()
