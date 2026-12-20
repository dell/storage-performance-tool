#!/bin/sh
# Linux side of a single authenticated staging channel. stdin belongs to
# the controller. Never run unverified files or consume input as shell code.
set -eu
umask 077
expected=$1
override=$2
dir=

cleanup() {
    [ -n "$dir" ] || return 0
    # Leave before rmdir. Disarm EXIT cleanup before changing directories
    # so no later trap can unlink relative names in the wrong directory.
    target=$dir
    dir=
    identity=$(stat -Lc '%d:%i' .) || return 1
    for attempt in 1 2; do
        /usr/bin/test . -ef "$target" || return 1
        rm -f -- probe upload || return 1
        cd / || return 1
        if rmdir -- "$target" 2>/dev/null; then return 0; fi
        # One SFTP put can create upload between rm and rmdir on EOF.
        # Re-enter only the same directory. Never remove other entries.
        [ "$attempt" = 1 ] || return 1
        cd -P -- "$target" || return 1
        [ "$(stat -Lc '%d:%i' .)" = "$identity" ] || return 1
    done
}

prepare() {
    root=$1
    case "$root" in /*) ;; *) return 1 ;; esac
    # HOME can contain characters outside the controller's safe_path grammar.
    case "$root/" in *[!a-zA-Z0-9/._\ -]*|*/../*) return 1 ;; esac
    made=$(mktemp -d -- "$root/.spt-worker.XXXXXXXXXXXX") || return 1
    cd -P -- "$made" || { rmdir -- "$made"; return 1; }
    dir=$made
    if cp /bin/true probe && chmod 500 probe && ./probe </dev/null; then
        # The upload must disappear while its descriptor is still open.
        # Some NFS clients retain a hidden link until the final close.
        exec 4< probe
        if rm -- probe && [ "$(stat -Lc %h /proc/self/fd/4)" = 0 ]; then
            exec 4<&-
            return 0
        fi
        exec 4<&-
    fi
    cleanup || exit 1
    return 1
}

matches() {
    sum=$(sha256sum < /proc/self/fd/3) || return 1
    [ "${sum%% *}" = "$expected" ]
}

trap 'cleanup || exit 1' EXIT
trap 'exit 1' HUP INT TERM PIPE
uname -sm
IFS= read -r action && [ "$action" = prepare ] || exit 1
candidate=$(command -v spt || true)
case "$candidate" in /*) ;; *) candidate= ;; esac
installed=false
if [ -f "$candidate" ] && [ -x "$candidate" ] && [ -r "$candidate" ]; then
    exec 3< "$candidate"
    if matches; then installed=true; else exec 3<&-; fi
fi
if "$installed"; then
    printf 'installed\n'
else
    if [ -n "$override" ]; then
        prepare "$override" || { printf 'unavailable\n'; exit 1; }
    else
        { [ -n "${HOME:-}" ] && prepare "$HOME/.cache"; } || prepare /tmp || { printf 'unavailable\n'; exit 1; }
    fi
    printf 'upload %s\n' "$dir"
    # Bound abandoned staging even when a partition prevents stdin EOF.
    # shellcheck disable=SC2016 # The child shell reads and checks the action.
    timeout 310 sh -c 'IFS= read -r action && [ "$action" = uploaded ]' || exit 1
    [ -f upload ] && [ ! -L upload ] || exit 1
    chmod 500 upload
    exec 3< upload
    cleanup
    matches || { printf 'mismatch\n'; exit 1; }
fi

printf '%s\n' "${sum%% *}"
IFS= read -r action && [ "$action" = version ] || exit 1
timeout 5 /proc/self/fd/3 version --json </dev/null
printf 'ready\n'
IFS= read -r action || exit 1
case "$action" in
    release) exit 0 ;;
    launch) set -- ;;
    "launch "*) set -- "--cgroup-slice=${action#launch }" ;;
    *) exit 1 ;;
esac
cd /
exec setsid --wait /proc/self/fd/3 node --worker-session "$@"
