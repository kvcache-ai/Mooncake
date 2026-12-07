/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2025. All rights reserved.
 *
 * ubs-io is licensed under the Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *      http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND, EITHER EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT, MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */

#ifndef ASCEND_NDS_H
#define ASCEND_NDS_H

/*
 * Ascend NPU Direct Storage — public C facade (GDS-shaped).
 *
 * This header wraps the statically linked XDS async primitives behind a
 * surface modelled on NVIDIA GPUDirect Storage (cuFile) so that GDS users can
 * migrate with minimal effort. All names are Ascend-flavoured (ndsFile* /
 * NDSfile*_t) to avoid symbol collisions when both libraries coexist.
 *
 * Lifecycle (mirrors cuFile):
 *   ndsFileDriverOpen()          // init driver (parameter-less)
 *   ndsFileRegisterFs(&fs)      // register filesystem topology (user-managed)
 *   ndsFileHandleRegister(&fh, &descr)   // bind an open fd to a handle
 *   ndsFileBufRegister(buf, len, 0)      // pin HBM/CMB VA for P2P
 *   ndsFileBatchIOSetUp(&batch, nr)      // create a batch context
 *   ndsFileBatchIOSubmit(batch, nr, params, NDS_FILE_IO_REGISTERED_MEM)
 *   ndsFileBatchIOGetStatus(batch, min, &got, events, timeout)
 *   ndsFileRead/Write(fh, buf, size, foff, boff)  // sync convenience
 *   ndsFileBatchIODestroy / ndsFileHandleDeregister / ndsFileBufDeregister
 *   ndsFileDeregisterFs(&fs) / ndsFileDriverClose()
 *
 * Conventions (deviate from cuFile only where noted):
 *   - Status functions return int: 0 on success, -errno on failure.
 *     ndsFileBatchIOSubmit returns the number of requests accepted or -errno.
 *   - ndsFileRead/Write and NDSfileIOEvents_t.ret report the native completion
 *     result as ssize_t: bytes transferred (>= 0) or -errno (< 0).
 *   - I/O is fully async via the batch API; sync read/write are convenience
 *     wrappers (submit + blocking reap). There are NO stream/async APIs.
 *   - Offsets / lengths / buffer addresses must be 512-byte aligned.
 *
 * Error codes use negative Linux errno values.
 *     -EINVAL  (22)  invalid argument — null pointer, zero or oversized
 *                    transfer, wrong handle type, zero batch capacity, etc.
 *     -ENODEV  (19)  driver not open — call ndsFileDriverOpen() first.
 *     -EBUSY   (16)  driver already open (duplicate ndsFileDriverOpen).
 *                   Driver close also returns this when calls or batches are active.
 *     -EPROTONOSUPPORT  XDS reports an unsupported user-space API version.
 *     -ENOMEM  (12)  out of memory (handle allocation).
 *     -EIO      (5)  I/O failure (including synchronous submission failure).
 *     -ETIMEDOUT (110) synchronous reap timeout — getevents did not return
 *                    the expected count within 30 s (ndsFileRead/Write).
 *     -ENOSYS  (38)  XDS did not return an I/O context on success.
 *     other -errno   passed through from XDS (e.g. -EACCES, -EFAULT,
 *                    -EBADF for permission / bad address / bad fd).
 *
 * Unsupported cuFile APIs (intentionally not declared):
 *   cuFileReadAsync / cuFileWriteAsync, cuFileStreamRegister / Deregister,
 *   cuFileBatchIOCancel, cuFileDriverGetProperties / SetPollMode / SetMax*
 *   (no driver tuning knobs). Define NDS_FILE_NO_ASYNC at build time to detect.
 */

#include <stdint.h>
#include <stddef.h>
#include <sys/types.h> /* off_t, ssize_t */
#include <time.h>      /* struct timespec */

#ifdef __cplusplus
extern "C" {
#endif

/* Compile-time marker: async-stream / tuning APIs are unavailable. */
#define NDS_FILE_NO_ASYNC 1

/* Opaque handle types (mirror cuFile). */
typedef void *NDSfileHandle_t;       /* registered file handle (wraps an fd) */
typedef void *NDSfileBatchHandle_t;  /* batch I/O context */

/* File handle descriptor (mirror CUfileDescr_t). */
enum NDSfileHandleType {
    NDS_FILE_HANDLE_TYPE_OPAQUE_FD = 1, /* Linux fd (the only supported type) */
};

typedef struct NDSfileDescr {
    enum NDSfileHandleType type;
    union {
        int fd; /* Linux open file / block-device fd */
    } handle;
} NDSfileDescr_t;

/*
 * Filesystem topology descriptor for ndsFileRegisterFs(). NDS requires the
 * underlying block-device fds to be registered explicitly (cuFileDriverOpen is
 * parameter-less and auto-detects; NDS exposes topology registration to the
 * user). Each fd must be opened with O_DIRECT by the caller. With the
 * current XDS implementation, the kernel topology remains active until
 * ndsFileDriverClose(); keep the topology fds open until then.
 */
typedef struct NDSfileFsDesc {
    const int *fs_fd;     /* topology fd array (caller-owned, kept open) */
    unsigned int fs_fd_cnt; /* >= 1 */
    unsigned int reserved; /* must be 0 */
} NDSfileFsDesc_t;

/* I/O opcode (mirror CUfileOpcode_t). */
typedef enum {
    NDS_FILE_READ = 0,
    NDS_FILE_WRITE = 1,
} NDSfileOpcode_t;

#define NDS_FILE_MAX_BATCH_IO 1024u
#define NDS_FILE_MAX_IOV 65536u
#define NDS_FILE_MAX_MEM_RANGES 8192u
#define NDS_FILE_IO_REGISTERED_MEM (1u << 0)

/* One segment of a batch request. */
typedef struct NDSfileIOVec {
    void *buf;
    size_t length;       /* transfer length in bytes, <= UINT32_MAX */
} NDSfileIOVec_t;

/* One vector request transfers consecutive file bytes to or from iov_count buffers. */
typedef struct NDSfileIOParams {
    void *bufPtr_bases;   /* device/host memory bases (NDSfileIOVec_t array) */
    off_t file_offset;    /* offset in the target file/device */
    off_t bufPtr_offset;  /* offset into each buffer base */
    size_t iov_count;     /* number of I/O vectors */
    NDSfileHandle_t fh;   /* registered file handle */
    NDSfileOpcode_t opcode;
    void *cookie;        /* echoed in completion events */
} NDSfileIOParams_t;

/* Completion status (mirror CUfileStatus_t). */
typedef enum {
    NDS_FILE_WAITING = 0x000001,
    NDS_FILE_PENDING = 0x000002,
    NDS_FILE_INVALID = 0x000004,
    NDS_FILE_CANCELED = 0x000008,
    NDS_FILE_COMPLETE = 0x000010,
    NDS_FILE_TIMEOUT = 0x000020,
    NDS_FILE_FAILED = 0x000040,
} NDSfileStatus_t;

typedef struct NDSfileIOEvents {
    void *cookie;
    NDSfileStatus_t status; /* NDS_FILE_COMPLETE if ret >= 0, NDS_FILE_FAILED if ret < 0 */
    ssize_t ret;           /* native completion: bytes transferred (>= 0) or -errno (< 0) */
} NDSfileIOEvents_t;

/* Buffer-register flags (GDS-compatible values; NDS ignores them, masks to 0). */
#define NDS_FILE_RDMA_REGISTER 1
#define NDS_FILE_RDMA_RELAXED_ORDERING (1 << 1)

/*
 * Initialise the NDS driver. Parameter-less (mirrors cuFileDriverOpen): the
 * filesystem topology is registered separately via ndsFileRegisterFs() after
 * the driver is open. Call once, single-threaded. Returns 0/-errno.
 */
int ndsFileDriverOpen(void);

/*
 * Register a filesystem topology after ndsFileDriverOpen(). The descriptor
 * and its fd array need to remain valid for the duration of the call.
 * Returns 0/-errno.
 */
int ndsFileRegisterFs(const NDSfileFsDesc_t *desc);

/*
 * Unregister the topology identified by the supplied fd values. With the
 * current XDS implementation this clears only facade bookkeeping; the kernel
 * topology remains active until ndsFileDriverClose(). Returns 0/-errno.
 */
int ndsFileDeregisterFs(const NDSfileFsDesc_t *desc);

/*
 * Tear down the driver, invalidate file handles and release registered
 * memory and topologies. Finish all NDS operations and destroy all batch
 * contexts first. Returns -EBUSY if a call is active or a batch still
 * exists, -ENODEV if the driver is already closed, or 0 on success.
 */
int ndsFileDriverClose(void);

/* Register an open fd as a file handle. Caller owns the fd (close it yourself
 * after deregister). Returns 0/-errno; *fh set on success. */
int ndsFileHandleRegister(NDSfileHandle_t *fh, const NDSfileDescr_t *descr);

/* Deregister a file handle without closing its fd. Use only a live handle. */
void ndsFileHandleDeregister(NDSfileHandle_t fh);

/* Pin / unpin a VA range for P2P. flags currently ignored (masked to 0).
 * Synchronous I/O auto-detects registered ranges. Batch I/O selects them
 * with NDS_FILE_IO_REGISTERED_MEM. Returns 0/-errno. */
int ndsFileBufRegister(void *buf, size_t length, int flags);

int ndsFileBufDeregister(void *buf);

/* Create / destroy a batch I/O context. nr is the native queue-size hint.
 * Destroy drains outstanding I/O and consumes the handle even if draining
 * reports an error. Complete concurrent use of this context before destroying
 * it. Returns 0/-errno. */
int ndsFileBatchIOSetUp(NDSfileBatchHandle_t *batch, unsigned nr);

int ndsFileBatchIODestroy(NDSfileBatchHandle_t batch);

/*
 * Submit one I/O control block per vector request. A nonnegative return gives
 * the number of leading entries accepted (possibly less than nr). A negative
 * return gives -errno and no entries were accepted. Each request's total
 * length must fit in ssize_t.
 * Reap accepted entries with ndsFileBatchIOGetStatus. The file handle, fd and
 * buffers must remain valid until completion. With NDS_FILE_IO_REGISTERED_MEM,
 * each iov must fit inside one registered range. Different iovs in the same
 * request can use different registered ranges. Pass 0 to use one-shot I/O
 * for all requests.
 */
int ndsFileBatchIOSubmit(NDSfileBatchHandle_t batch, unsigned nr,
                         const NDSfileIOParams_t *params, unsigned flags);

/*
 * Reap completions: wait for at least min_nr, up to *nr (capacity). On return
 * *nr holds the actual event count. timeout NULL = wait forever, {0,0} =
 * non-blocking. Returns 0/-errno (see NDSfileIOEvents_t.ret for per-event).
 */
int ndsFileBatchIOGetStatus(NDSfileBatchHandle_t batch, unsigned min_nr,
                            unsigned *nr, NDSfileIOEvents_t *events,
                            struct timespec *timeout);

/* Synchronous read/write convenience (NDS is async-only internally). Uses an
 * ephemeral context per call. Returns the native completion's byte count
 * (>= 0) or -errno (< 0). Compare the result with size for a full transfer. */
ssize_t ndsFileRead(NDSfileHandle_t fh, void *buf, size_t size, off_t file_offset, off_t bufPtr_offset);

ssize_t ndsFileWrite(NDSfileHandle_t fh, const void *buf, size_t size, off_t file_offset, off_t bufPtr_offset);

/* Write the driver UAPI version (major << 8 | minor) from the most recent
 * successful driver open, or 0 before the first successful open.
 * Returns 0 on success or -EINVAL if version is NULL. */
int ndsFileGetVersion(int *version);

#ifdef __cplusplus
}
#endif
#endif /* ASCEND_NDS_H */

/*
木兰宽松许可证, 第2版

木兰宽松许可证， 第2版

2020年1月 http://license.coscl.org.cn/MulanPSL2

您对“软件”的复制、使用、修改及分发受木兰宽松许可证，第2版（“本许可证”）的如下条款的约束：

0.   定义

“软件” 是指由“贡献”构成的许可在“本许可证”下的程序和相关文档的集合。

“贡献” 是指由任一“贡献者”许可在“本许可证”下的受版权法保护的作品。

“贡献者” 是指将受版权法保护的作品许可在“本许可证”下的自然人或“法人实体”。

“法人实体” 是指提交贡献的机构及其“关联实体”。

“关联实体” 是指，对“本许可证”下的行为方而言，控制、受控制或与其共同受控制的机构，此处的控制是指有受控方或共同受控方至少50%直接或间接的投票权、资金或其他有价证券。

1.   授予版权许可

每个“贡献者”根据“本许可证”授予您永久性的、全球性的、免费的、非独占的、不可撤销的版权许可，您可以复制、使用、修改、分发其“贡献”，不论修改与否。

2.   授予专利许可

每个“贡献者”根据“本许可证”授予您永久性的、全球性的、免费的、非独占的、不可撤销的（根据本条规定撤销除外）专利许可，供您制造、委托制造、使用、许诺销售、销售、进口其“贡献”或以其他方式转移其“贡献”。前述专利许可仅限于“贡献者”现在或将来拥有或控制的其“贡献”本身或其“贡献”与许可“贡献”时的“软件”结合而将必然会侵犯的专利权利要求，不包括对“贡献”的修改或包含“贡献”的其他结合。如果您或您的“关联实体”直接或间接地，就“软件”或其中的“贡献”对任何人发起专利侵权诉讼（包括反诉或交叉诉讼）或其他专利维权行动，指控其侵犯专利权，则“本许可证”授予您对“软件”的专利许可自您提起诉讼或发起维权行动之日终止。

3.   无商标许可

“本许可证”不提供对“贡献者”的商品名称、商标、服务标志或产品名称的商标许可，但您为满足第4条规定的声明义务而必须使用除外。

4.   分发限制

您可以在任何媒介中将“软件”以源程序形式或可执行形式重新分发，不论修改与否，但您必须向接收者提供“本许可证”的副本，并保留“软件”中的版权、商标、专利及免责声明。

5.   免责声明与责任限制

“软件”及其中的“贡献”在提供时不带任何明示或默示的担保。在任何情况下，“贡献者”或版权所有者不对任何人因使用“软件”或其中的“贡献”而引发的任何直接或间接损失承担责任，不论因何种原因导致或者基于何种法律理论,即使其曾被建议有此种损失的可能性。

6.   语言

“本许可证”以中英文双语表述，中英文版本具有同等法律效力。如果中英文版本存在任何冲突不一致，以中文版为准。

条款结束

如何将木兰宽松许可证，第2版，应用到您的软件

如果您希望将木兰宽松许可证，第2版，应用到您的新软件，为了方便接收者查阅，建议您完成如下三步：

1， 请您补充如下声明中的空白，包括软件名、软件的首次发表年份以及您作为版权人的名字；

2， 请您在软件包的一级目录下创建以“LICENSE”为名的文件，将整个许可证文本放入该文件中；

3， 请将如下声明文本放入每个源文件的头部注释中。

Copyright (c) Huawei Technologies Co., Ltd. 2024-2026
ubs-io is licensed under Mulan PSL v2.
You can use this software according to the terms and conditions of the Mulan PSL v2.
You may obtain a copy of Mulan PSL v2 at:
         http://license.coscl.org.cn/MulanPSL2
THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
See the Mulan PSL v2 for more details.


Mulan Permissive Software License，Version 2

Mulan Permissive Software License，Version 2 (Mulan PSL v2)

January 2020 http://license.coscl.org.cn/MulanPSL2

Your reproduction, use, modification and distribution of the Software shall be subject to Mulan PSL v2 (this License) with the following terms and conditions:

0. Definition

Software means the program and related documents which are licensed under this License and comprise all Contribution(s).

Contribution means the copyrightable work licensed by a particular Contributor under this License.

Contributor means the Individual or Legal Entity who licenses its copyrightable work under this License.

Legal Entity means the entity making a Contribution and all its Affiliates.

Affiliates means entities that control, are controlled by, or are under common control with the acting entity under this License, ‘control’ means direct or indirect ownership of at least fifty percent (50%) of the voting power, capital or other securities of controlled or commonly controlled entity.

1. Grant of Copyright License

Subject to the terms and conditions of this License, each Contributor hereby grants to you a perpetual, worldwide, royalty-free, non-exclusive, irrevocable copyright license to reproduce, use, modify, or distribute its Contribution, with modification or not.

2. Grant of Patent License

Subject to the terms and conditions of this License, each Contributor hereby grants to you a perpetual, worldwide, royalty-free, non-exclusive, irrevocable (except for revocation under this Section) patent license to make, have made, use, offer for sale, sell, import or otherwise transfer its Contribution, where such patent license is only limited to the patent claims owned or controlled by such Contributor now or in future which will be necessarily infringed by its Contribution alone, or by combination of the Contribution with the Software to which the Contribution was contributed. The patent license shall not apply to any modification of the Contribution, and any other combination which includes the Contribution. If you or your Affiliates directly or indirectly institute patent litigation (including a cross claim or counterclaim in a litigation) or other patent enforcement activities against any individual or entity by alleging that the Software or any Contribution in it infringes patents, then any patent license granted to you under this License for the Software shall terminate as of the date such litigation or activity is filed or taken.

3. No Trademark License

No trademark license is granted to use the trade names, trademarks, service marks, or product names of Contributor, except as required to fulfill notice requirements in section 4.

4. Distribution Restriction

You may distribute the Software in any medium with or without modification, whether in source or executable forms, provided that you provide recipients with a copy of this License and retain copyright, patent, trademark and disclaimer statements in the Software.

5. Disclaimer of Warranty and Limitation of Liability

THE SOFTWARE AND CONTRIBUTION IN IT ARE PROVIDED WITHOUT WARRANTIES OF ANY KIND, EITHER EXPRESS OR IMPLIED. IN NO EVENT SHALL ANY CONTRIBUTOR OR COPYRIGHT HOLDER BE LIABLE TO YOU FOR ANY DAMAGES, INCLUDING, BUT NOT LIMITED TO ANY DIRECT, OR INDIRECT, SPECIAL OR CONSEQUENTIAL DAMAGES ARISING FROM YOUR USE OR INABILITY TO USE THE SOFTWARE OR THE CONTRIBUTION IN IT, NO MATTER HOW IT’S CAUSED OR BASED ON WHICH LEGAL THEORY, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGES.

6. Language

THIS LICENSE IS WRITTEN IN BOTH CHINESE AND ENGLISH, AND THE CHINESE VERSION AND ENGLISH VERSION SHALL HAVE THE SAME LEGAL EFFECT. IN THE CASE OF DIVERGENCE BETWEEN THE CHINESE AND ENGLISH VERSIONS, THE CHINESE VERSION SHALL PREVAIL.

END OF THE TERMS AND CONDITIONS

How to Apply the Mulan Permissive Software License，Version 2 (Mulan PSL v2) to Your Software

To apply the Mulan PSL v2 to your work, for easy identification by recipients, you are suggested to complete following three steps:

i. Fill in the blanks in following statement, including insert your software name, the year of the first publication of your software, and your name identified as the copyright owner;

ii. Create a file named "LICENSE" which contains the whole context of this License in the first directory of your software package;

iii. Attach the statement to the appropriate annotated syntax at the beginning of each source file.

Copyright (c) Huawei Technologies Co., Ltd. 2024-2026
ubs-io is licensed under Mulan PSL v2.
You can use this software according to the terms and conditions of the Mulan PSL v2.
You may obtain a copy of Mulan PSL v2 at:
         http://license.coscl.org.cn/MulanPSL2
THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
See the Mulan PSL v2 for more details.
*/
