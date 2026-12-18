# Copyright (c) 2022-2023, PostgreSQL Global Development Group

test_parse_relation_hooks_sources = files(
  'test_parse_relation_hooks.c',
)

if host_system == 'windows'
  test_parse_relation_hooks_sources += rc_lib_gen.process(win32ver_rc, extra_args: [
    '--NAME', 'test_parse_relation_hooks',
    '--FILEDESC', 'test_parse_relation_hooks - test parser relation providers',])
endif

test_parse_relation_hooks = shared_module('test_parse_relation_hooks',
  test_parse_relation_hooks_sources,
  kwargs: pg_test_mod_args,
)
test_install_libs += test_parse_relation_hooks

tests += {
  'name': 'test_parse_relation_hooks',
  'sd': meson.current_source_dir(),
  'bd': meson.current_build_dir(),
  'regress': {
    'sql': [
      'test_parse_relation_hooks',
    ],
  },
}
