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
    # Only unlink our own names in the directory we entered. Never follow
    # a replaced parent or recursively remove unexpected contents.
    rm -f -- probe upload || return 1
    /usr/bin/test . -ef "$dir" || return 1
    rmdir -- "$dir" || return 1
    dir=
}

prepare() {
    root=$1
    case "$root" in /*) ;; *) return 1 ;; esac
    made=$(mktemp -d -- "$root/.spt-worker.XXXXXXXXXXXX") || return 1
    cd -P -- "$made" || { rmdir -- "$made"; return 1; }
    dir=$made
    if cp /bin/true probe && chmod 500 probe && ./probe </dev/null; then
        rm -- probe
        return 0
    fi
    cleanup || exit 1
    return 1
}

matches() {
    sum=$(sha256sum < /proc/self/fd/3) || return 1
    [ "${sum%% *}" = "$expected" ]
}

trap 'cleanup || exit 1' EXIT
trap 'exit 1' HUP INT TERM
uname -sm
IFS= read -r action && [ "$action" = prepare ] || exit 1
candidate=$(command -v spt || true)
case "$candidate" in /*) ;; *) candidate= ;; esac
installed=false
if [ -f "$candidate" ] && [ -x "$candidate" ]; then
    exec 3< "$candidate"
    if matches; then installed=true; else exec 3<&-; fi
fi
if "$installed"; then
    printf 'installed\n'
else
    if [ -n "$override" ]; then
        prepare "$override" || { printf 'unavailable\n'; exit 1; }
    else
        prepare "$HOME/.cache" || prepare /tmp || { printf 'unavailable\n'; exit 1; }
    fi
    printf 'upload %s\n' "$dir"
    # Bound abandoned staging even when a partition prevents stdin EOF.
    # shellcheck disable=SC2016 # The child shell reads and checks the action.
    timeout 310 sh -c 'IFS= read -r action && [ "$action" = uploaded ]' || exit 1
    [ -f upload ] && [ ! -L upload ] || exit 1
    chmod 500 upload
    exec 3< upload
    cleanup
    cd /
    matches || { printf 'mismatch\n'; exit 1; }
fi

printf '%s\n' "${sum%% *}"
IFS= read -r action && [ "$action" = version ] || exit 1
timeout 5 /proc/self/fd/3 version --json </dev/null
printf 'ready\n'
IFS= read -r action && [ "$action" = release ] || exit 1
