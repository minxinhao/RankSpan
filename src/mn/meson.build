project('vernier_mn', ['c', 'cpp'],
  default_options: ['cpp_std=c++20', 'buildtype=release', 'optimization=2'])

fs = import('fs')
repo = fs.parent(fs.parent(meson.current_source_dir()))
sdk = '/opt/mellanox/doca'
add_project_arguments('-DDOCA_ALLOW_EXPERIMENTAL_API', language: ['c', 'cpp'])

threads = dependency('threads')
verbs = dependency('libibverbs')
numa = dependency('numa')
doca = [dependency('doca-common'), dependency('doca-dma'), dependency('doca-argp')]
includes = include_directories(
  repo / 'include',
  repo / 'include/delta',
  repo / 'include/rdma',
  repo / 'third_party',
  sdk / 'samples/doca_dma',
  sdk / 'samples',
  sdk,
  sdk / 'applications/common')
sdk_sources = [
  sdk / 'samples/doca_dma/dma_common.c',
  sdk / 'samples/common.c',
  sdk / 'applications/common/utils.c',
]
rdma = static_library('dpu_native_rdma', [
    repo / 'src/rdma/aiordma.cc',
  ], dependencies: [threads, verbs, numa], include_directories: includes)

executable('vernier_mn', ['art_host.cc'] + sdk_sources,
  include_directories: includes, dependencies: [threads, verbs, numa] + doca,
  link_with: rdma, link_args: ['-static-libstdc++', '-static-libgcc'])
