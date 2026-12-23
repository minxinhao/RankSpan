#!/usr/bin/env python3
"""Stage the installed DOCA resource helpers and the Vernier DPA endpoint."""

from pathlib import Path
import re
import shutil
import sys

if len(sys.argv) != 2:
    sys.exit('usage: stage_sdk.py NEW_STAGING_DIRECTORY')
source = Path(__file__).resolve().parent
root = source.parents[1]
headers = root / 'include'
destination = Path(sys.argv[1]).resolve()
sdk = Path('/opt/mellanox/doca')
dpa_samples = sdk / 'samples/doca_dpa'
sdk_sample = dpa_samples / 'dpa_verbs_initiator_target'
project = destination / 'samples/doca_dpa/dpa_verbs_initiator_target'

project.parent.mkdir(parents=True, exist_ok=True)
shutil.copytree(sdk_sample, project)
for relative in ('VERSION', 'samples/common.c', 'samples/common.h',
                 'samples/doca_dpa/dpa_common.c', 'samples/doca_dpa/dpa_common.h',
                 'samples/doca_dpa/build_dpacc_samples.sh'):
    (destination / relative).symlink_to(sdk / relative)
# The installed DMA samples on BF3 include this helper from the SDK root.
common_utils = sdk / 'samples/common_utils.h'
if common_utils.exists():
    (destination / 'samples/common_utils.h').symlink_to(common_utils)
for name in ('dma_common.c', 'dma_common.h'):
    (project / name).symlink_to(sdk / 'samples/doca_dma' / name)
for name in ('protocol.h', 'channel.h'):
    shutil.copy2(source / name, project / 'common')
for name in ('dpu_scan_corpus.h', 'base_prefix_frame.h', 'base_rank_record.h'):
    shutil.copy2(headers / 'replica' / name, project / 'common')
for name in ('bi_delta_replica.h', 'bi_delta_live.h', 'marked_ds_length.h'):
    shutil.copy2(headers / 'delta' / name, project / 'common')
shutil.copy2(root / 'test/bi_prefill_test.cc', project / 'host/bi-prefill-test.cc')
shutil.copy2(source / 'prefill.cc', project / 'host')
shutil.copy2(source / 'hot_scan.cc', project / 'host')
shutil.copy2(source / 'arm_base_build.cc', project / 'host')
shutil.copy2(root / 'third_party/lz4/lz4.h', project / 'host')
shutil.copy2(headers / 'replica/dpu_dma.hh', project / 'host')
shutil.copy2(source / 'device.c', project / 'device/dpa_verbs_initiator_target_kernels_dev.c')
shutil.copy2(source / 'service.inc', project / 'host')

host = project / 'host/dpa_verbs_initiator_target_sample.c'
text = host.read_text()
text = text[:text.index('static doca_error_t init_datapath_attr_in_dpa')]
text = text.replace('"../common/dpa_verbs_initiator_target_common_defs.h"', '"../common/channel.h"')
text = re.sub(r'^doca_dpa_func_t (?:initiator|target)_.*;\n', '', text, flags=re.M)
text += '\n#include "service.inc"\n'
text = text.replace('struct dpa_thread_arg', 'struct DpaDeltaChannel')
for pattern in ('sizeof(uint64_t), &resources->local_dpa_buff_addr',
                'resources->local_dpa_buff_addr, 0, sizeof(uint64_t)',
                'memrange_len = sizeof(uint64_t)'):
    assert text.count(pattern) == 1, pattern
    text = text.replace(pattern, pattern.replace('sizeof(uint64_t)', 'DpaMailboxBytes'))

first = text.index('\tif (cfg->is_target) {\n\t\tstatus = doca_dpa_thread_set_func_arg')
last = text.index('\tstatus = doca_dpa_thread_start', first)
failure_label = 'destroy_mmap_obj' if 'destroy_mmap_obj:' in text[last:] else 'destroy_resources'
assert failure_label + ':' in text[last:]
text = text[:first] + '''\tstatus = doca_dpa_thread_set_func_arg(resources->dpa_thread,
\t                                     &dpa_delta_handler, resources->dpa_thread_arg_dev_ptr);
\tif (status != DOCA_SUCCESS)
\t\tgoto destroy_mmap_obj;

'''.replace('goto destroy_mmap_obj;', f'goto {failure_label};') + text[last:]
text = text.replace('extern struct doca_dpa_app', 'doca_dpa_func_t dpa_delta_handler;\nextern struct doca_dpa_app', 1)
assert 'doca_dpa_func_t dpa_delta_handler;' in text
mtu = 'doca_verbs_qp_attr_set_path_mtu(verbs_qp_attr, DOCA_MTU_SIZE_1K_BYTES)'
assert text.count(mtu)==1
text = text.replace(mtu, 'doca_verbs_qp_attr_set_path_mtu(verbs_qp_attr, path_mtu)')
text = text.replace('queue_size = 4;', 'queue_size = 32;')
text = text.replace('VERBS_SAMPLE_QUEUE_SIZE (4)', 'VERBS_SAMPLE_QUEUE_SIZE (16)')
# RC WRITE uses one 16-byte control and one 16-byte address segment in addition
# to the data SGEs. External SQ memory must cover the rounded WQEBB capacity.
text = text.replace('VERBS_SAMPLE_MAX_SEND_SEGS (1)', 'VERBS_SAMPLE_MAX_SEND_SEGS (30)')
sq = 'next_power_of_two(sq_size) * VERBS_SAMPLE_WQEBB_SIZE'
assert text.count(sq) == 1
text = text.replace(sq, 'next_power_of_two(sq_size * ((32 + 16 * VERBS_SAMPLE_MAX_SEND_SEGS + '
                    'VERBS_SAMPLE_WQEBB_SIZE - 1) / VERBS_SAMPLE_WQEBB_SIZE)) * VERBS_SAMPLE_WQEBB_SIZE')
text = text.replace('tmp_status = doca_sync_event_destroy(resources->comp_event);',
                    'tmp_status = doca_sync_event_destroy(resources->comp_event);\n\tresources->comp_event = NULL;')
# The installed sample leaves the incoming READ depth at its default.
# A grouped Base QP can have one READ outstanding from each of four sources.
signature = 'static doca_error_t connect_verbs_qp(struct verbs_resources *resources)'
assert text.count(signature) == 1
text = text.replace(signature, signature[:-1] + ', unsigned incoming_reads, enum doca_mtu_size path_mtu)')
transition = '\t/* Modify QP - INIT2RTR */'
assert text.count(transition) == 1
text = text.replace(transition, """\tif (incoming_reads) {
\t\tstatus = doca_verbs_qp_attr_set_max_dest_rd_atomic(verbs_qp_attr, incoming_reads);
\t\tif (status != DOCA_SUCCESS)
\t\t\tgoto destroy_verbs_qp_attr;
\t}

""" + transition)
mask = 'DOCA_VERBS_QP_ATTR_PATH_MTU | DOCA_VERBS_QP_ATTR_AH_ATTR);'
assert text.count(mask) == 1
text = text.replace(mask, mask[:-2] +
                    ' |\\n\\t\\t\\t\\t\\t      (incoming_reads ? DOCA_VERBS_QP_ATTR_MAX_DEST_RD_ATOMIC : 0));'.replace('\\n', '\n').replace('\\t', '\t'))
host.write_text(text)

meson = project / 'meson.build'
text = meson.read_text().replace("project('DOCA_SAMPLE', 'C',", "project('DOCA_SAMPLE', 'C', 'cpp',")
text = text.replace("default_options: ['buildtype=debug']", "default_options: ['buildtype=release', 'cpp_std=c++20']")
text = text.replace("language: ['c'])", "language: ['c', 'cpp'])")
text = text.replace("sample_dependencies += dependency('doca-verbs')",
                    "sample_dependencies += dependency('doca-verbs')\nsample_dependencies += dependency('doca-dma')\nsample_dependencies += declare_dependency(link_args: ['-l:liblz4.so.1'])")
text = text.replace("SAMPLE_NAME + '_main.c',", "'host/prefill.cc',\n\t'host/hot_scan.cc',\n\t'host/arm_base_build.cc',\n\t'dma_common.c',")
text = text.replace("include_directories('..')", "include_directories('..', '.')")
text = text.replace("executable('doca_' + SAMPLE_NAME, sample_srcs,", "executable('dpa_delta_service', sample_srcs,")
meson.write_text(text + """\nbi_delta_test = executable('bi-delta-prefill-test',
    ['host/bi-prefill-test.cc', 'host/prefill.cc', 'host/hot_scan.cc',
     'dma_common.c', '../dpa_common.c', '../../common.c'],
    dependencies: sample_dependencies, include_directories: sample_inc_dirs,
    install: false)
test('Bi-Delta prefix and rolling refresh', bi_delta_test,
     env: ['DMINDEX_ART_RA_BI_DELTA=1'])
test('Side/Len prefix and rolling refresh', bi_delta_test,
     env: ['DMINDEX_ART_RA_BI_DELTA=1', 'DMINDEX_ART_RA_BIDELTA_SPEC_SIDE=1'])
""")
print(project)
