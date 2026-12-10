#!/usr/bin/env python3
"""How the RavenDB PAL (librvnpal) behaves on macOS volumes, before (62003) and after (62004) directory sync was enabled.

Raw checks: fcntl(F_FULLFSYNC) and fsync() on a directory and on a file, per volume, and their cost.
PAL checks (each version in its own process, as both dylibs have the same install name): create a data file in new nested
directories, grow it, open and truncate a journal, write a header file - every call that now syncs a directory - and the time
of 200 data file growths.
"""
import ctypes, errno, fcntl, json, os, platform, subprocess, sys, time, uuid

HERE = os.path.dirname(os.path.abspath(__file__))
ARCH = 'arm64' if platform.machine() == 'arm64' else 'x64'
CODES = {0: 'SUCCESS', -1: 'FAIL', 1: 'FAIL_OPEN_FILE', 2: 'FAIL_SEEK_FILE', 3: 'FAIL_WRITE_FILE', 4: 'FAIL_SYNC_FILE',
         5: 'FAIL_NOMEM', 6: 'FAIL_STAT_FILE', 9: 'FAIL_FLUSH_FILE', 11: 'FAIL_PWRITE', 12: 'FAIL_PWRITE_WITH_RETRIES',
         13: 'FAIL_MMAP64', 19: 'FAIL_TRUNCATE_FILE', 21: 'FAIL_ALLOC_FILE', 27: 'FAIL_CALLOC', 29: 'FAIL_CREATE_DIRECTORY',
         30: 'FAIL_NOT_DIRECTORY', 31: 'FAIL_BROKEN_LINK', 32: 'FAIL_GET_REAL_PATH'}
F_BARRIERFSYNC = 85


def code(rc, detail):
    name = CODES.get(rc, str(rc))
    return name if rc == 0 else f'{name} ({errno.errorcode.get(detail, detail)})'


def try_call(fn):
    try:
        fn()
        return 'ok'
    except OSError as e:
        return errno.errorcode.get(e.errno, str(e.errno))


def timed(fn, n):
    start = time.perf_counter()
    for _ in range(n):
        fn()
    return (time.perf_counter() - start) / n * 1000


# ---------------------------------------------------------------- PAL checks, run in a child process per version
def pal_child(version, base):
    lib = ctypes.CDLL(os.path.join(HERE, f'librvnpal.mac.{ARCH}.{version}.dylib'))
    vp, i64, i32 = ctypes.c_void_p, ctypes.c_int64, ctypes.c_int32
    P = ctypes.POINTER
    lib.rvn_get_pal_ver.restype = i32
    lib.rvn_create_and_mmap64_file.restype = i32
    lib.rvn_create_and_mmap64_file.argtypes = [ctypes.c_char_p, i64, i32, P(vp), P(vp), P(i64), P(i32)]
    lib.rvn_allocate_more_space.restype = i32
    lib.rvn_allocate_more_space.argtypes = [i64, vp, P(vp), P(i32)]
    lib.rvn_open_journal_for_writes.restype = i32
    lib.rvn_open_journal_for_writes.argtypes = [ctypes.c_char_p, i32, i64, i32, P(vp), P(i64), P(i32)]
    lib.rvn_truncate_journal.restype = i32
    lib.rvn_truncate_journal.argtypes = [vp, i64, P(i32)]
    lib.rvn_write_header.restype = i32
    lib.rvn_write_header.argtypes = [ctypes.c_char_p, vp, i32, P(i32)]

    out = {'version': lib.rvn_get_pal_ver()}
    run = os.path.join(base, f'run-{version}-{uuid.uuid4().hex[:8]}')
    nested = os.path.join(run, 'a', 'b')  # does not exist yet: the create makes (and syncs) both levels
    err, h, addr, size = i32(), vp(), vp(), i64()

    rc = lib.rvn_create_and_mmap64_file(os.path.join(nested, 'data.voron').encode(), 64 * 1024, 0, ctypes.byref(h), ctypes.byref(addr), ctypes.byref(size), ctypes.byref(err))
    out['create data file in new dirs'] = code(rc, err.value)
    if rc == 0:
        rc = lib.rvn_allocate_more_space(2 * 1024 * 1024, h, ctypes.byref(addr), ctypes.byref(err))
        out['grow data file'] = code(rc, err.value)

    os.makedirs(nested, exist_ok=True)
    jh, jsize = vp(), i64()
    rc = lib.rvn_open_journal_for_writes(os.path.join(nested, '0001.journal').encode(), 0, 256 * 1024, 1, ctypes.byref(jh), ctypes.byref(jsize), ctypes.byref(err))
    out['open journal'] = code(rc, err.value)
    if rc == 0:
        rc = lib.rvn_truncate_journal(jh, 128 * 1024, ctypes.byref(err))
        out['truncate journal'] = code(rc, err.value)

    header = ctypes.create_string_buffer(b'\x01' * 64)
    rc = lib.rvn_write_header(os.path.join(nested, 'headers.one').encode(), header, 64, ctypes.byref(err))
    out['write header'] = code(rc, err.value)

    if os.environ.get('PROBE_TIMING') == '1':
        g, gaddr, gsize = vp(), vp(), i64()
        rc = lib.rvn_create_and_mmap64_file(os.path.join(run, 'grow.voron').encode(), 64 * 1024, 0, ctypes.byref(g), ctypes.byref(gaddr), ctypes.byref(gsize), ctypes.byref(err))
        if rc == 0:
            n, length = 200, 64 * 1024
            start = time.perf_counter()
            failed = 0
            for _ in range(n):
                length += 64 * 1024
                if lib.rvn_allocate_more_space(length, g, ctypes.byref(gaddr), ctypes.byref(err)) != 0:
                    failed += 1
            out['ms per growth (200)'] = round((time.perf_counter() - start) / n * 1000, 3)
            out['growth failures'] = failed
    print(json.dumps(out))


def run_pal(version, base, timing=False):
    env = dict(os.environ, PROBE_TIMING='1' if timing else '0')
    p = subprocess.run([sys.executable, '-I', __file__, 'pal', version, base], capture_output=True, text=True, env=env)
    if p.returncode != 0:
        return {'crashed': f'exit {p.returncode}: {p.stderr.strip()[-300:]}'}
    return json.loads(p.stdout.strip().splitlines()[-1])


# ---------------------------------------------------------------- volumes
def attach_image(fs, name):
    img = f'/tmp/{name}.dmg'
    if os.path.exists(img):
        os.remove(img)
    subprocess.run(['hdiutil', 'create', '-size', '300m', '-fs', fs, '-volname', name, img], check=True, capture_output=True)
    out = subprocess.run(['hdiutil', 'attach', img, '-nobrowse'], check=True, capture_output=True, text=True).stdout
    return [line.split('\t')[-1].strip() for line in out.strip().splitlines() if '/Volumes/' in line][-1]


def fs_type(path):
    # the file system of the longest mount point that contains path, e.g. "/dev/disk4s1 on /Volumes/EXFAT (exfat, local, ...)"
    real = os.path.realpath(path)
    best, kind = '', '?'
    for line in subprocess.run(['mount'], capture_output=True, text=True).stdout.splitlines():
        try:
            mount_point, rest = line.split(' on ', 1)[1].rsplit(' (', 1)
        except (IndexError, ValueError):
            continue
        if (real == mount_point or real.startswith(mount_point.rstrip('/') + '/')) and len(mount_point) > len(best):
            best, kind = mount_point, rest.split(',')[0]
    return kind


def raw_checks(path):
    d = os.path.join(path, f'raw-{uuid.uuid4().hex[:8]}')
    os.makedirs(d)
    fd = os.open(d, os.O_RDONLY)
    ffd = os.open(os.path.join(d, 'f.bin'), os.O_RDWR | os.O_CREAT, 0o600)
    os.write(ffd, b'x' * 4096)
    res = {
        'dir F_FULLFSYNC': try_call(lambda: fcntl.fcntl(fd, fcntl.F_FULLFSYNC)),
        'dir F_BARRIERFSYNC': try_call(lambda: fcntl.fcntl(fd, F_BARRIERFSYNC)),
        'dir fsync': try_call(lambda: os.fsync(fd)),
        'file F_FULLFSYNC': try_call(lambda: fcntl.fcntl(ffd, fcntl.F_FULLFSYNC)),
    }
    if res['dir F_FULLFSYNC'] == 'ok':
        res['ms per dir F_FULLFSYNC'] = round(timed(lambda: fcntl.fcntl(fd, fcntl.F_FULLFSYNC), 50), 3)
    if res['dir fsync'] == 'ok':
        res['ms per dir fsync'] = round(timed(lambda: os.fsync(fd), 50), 3)
    os.close(ffd)
    os.close(fd)
    return res


def main():
    volumes = [('APFS (boot volume)', os.environ.get('RUNNER_TEMP', '/tmp'))]
    for fs, name in (('APFS', 'APFSIMG'), ('HFS+', 'HFSPLUS'), ('ExFAT', 'EXFAT'), ('MS-DOS FAT32', 'FAT32')):
        try:
            volumes.append((f'{fs} (disk image)', attach_image(fs, name)))
        except subprocess.CalledProcessError as e:
            print(f'could not create {fs} image: {e.stderr}', file=sys.stderr)
    smb = os.environ.get('SMB_DIR')
    if smb and os.path.isdir(smb):
        volumes.append(('SMB (localhost share)', smb))
    else:
        print('no SMB share mounted, SMB not tested', file=sys.stderr)

    results = []
    for label, path in volumes:
        row = {'volume': label, 'path': path, 'fs': fs_type(path), 'raw': raw_checks(path)}
        timing = label.startswith('APFS (boot')
        row['pal'] = {v: run_pal(v, path) for v in ('62003', '62004', '62006')}
        if timing:
            # two runs of each, interleaved, so drift does not favour one version
            row['timing'] = [run_pal(v, path, timing=True) for v in ('62004', '62006', '62006', '62004')]
        results.append(row)

    print('RESULT_JSON ' + json.dumps({'arch': ARCH, 'macos': platform.mac_ver()[0], 'results': results}))

    lines = [f'## librvnpal on macOS {platform.mac_ver()[0]} ({ARCH})', '',
             '| Volume | fs | dir F_FULLFSYNC | dir fsync | file F_FULLFSYNC | ms dir F_FULLFSYNC | ms dir fsync |',
             '|---|---|---|---|---|---|---|']
    for r in results:
        raw = r['raw']
        lines.append(f"| {r['volume']} | {r['fs']} | {raw['dir F_FULLFSYNC']} | {raw['dir fsync']} | {raw['file F_FULLFSYNC']} | "
                     f"{raw.get('ms per dir F_FULLFSYNC', '-')} | {raw.get('ms per dir fsync', '-')} |")
    lines += ['', '| Volume | PAL | create in new dirs | grow | open journal | truncate journal | write header |', '|---|---|---|---|---|---|---|']
    for r in results:
        for v, p in r['pal'].items():
            if 'crashed' in p:
                lines.append(f"| {r['volume']} | {v} | crashed: {p['crashed']} | | | | |")
                continue
            lines.append(f"| {r['volume']} | {p['version']} | {p.get('create data file in new dirs')} | {p.get('grow data file', '-')} | "
                         f"{p.get('open journal')} | {p.get('truncate journal', '-')} | {p.get('write header')} |")
    for r in results:
        for t in r.get('timing', []):
            lines.append(f"\ntiming {r['volume']}: PAL {t.get('version')} {t.get('ms per growth (200)')} ms per growth, failures {t.get('growth failures')}")
    summary = '\n'.join(lines)
    print(summary)
    if os.environ.get('GITHUB_STEP_SUMMARY'):
        with open(os.environ['GITHUB_STEP_SUMMARY'], 'a') as f:
            f.write(summary + '\n')


if __name__ == '__main__':
    if len(sys.argv) > 1 and sys.argv[1] == 'pal':
        pal_child(sys.argv[2], sys.argv[3])
    else:
        main()
