#!/bin/sh
# Inspects one stripped executable and prints its release record: ELF64,
# x86-64, no interpreter, no shared object dependencies, no symbol table,
# and the stripped size against the 3,000,000 byte target.
# usage: inspect-elf.sh BINARY
set -eu
exe=${1:?usage: inspect-elf.sh BINARY}
header=$(readelf -h "$exe")
type=$(printf '%s\n' "$header" | sed -n 's/^ *Type: *\([A-Z]*\).*/\1/p')
printf '%s\n' "$header" | grep -Eq '^ *Class: *ELF64$' || { echo "$exe: not ELF64" >&2; exit 1; }
printf '%s\n' "$header" | grep -Eq '^ *Machine: *Advanced Micro Devices X86-64$' || { echo "$exe: not x86-64" >&2; exit 1; }
case "$type" in EXEC|DYN) ;; *) echo "$exe: type $type is not an executable" >&2; exit 1 ;; esac
if readelf -lW "$exe" | grep -Eq '^ *INTERP '; then echo "$exe: has a dynamic interpreter" >&2; exit 1; fi
if readelf -dW "$exe" 2>/dev/null | grep -Eq '\(NEEDED\)'; then echo "$exe: needs shared objects" >&2; exit 1; fi
if readelf -SW "$exe" | grep -Eq '\.symtab +'; then echo "$exe: has a symbol table" >&2; exit 1; fi
bytes=$(stat -c %s "$exe")
if [ "$bytes" -lt 3000000 ]; then target=met; else target=missed; fi
build=$("$exe" --version) || { echo "$exe: --version failed" >&2; exit 1; }
build=${build#acporter }
echo "RELEASE_RECORD | elf | target=x86_64-unknown-linux-musl class=ELF64 machine=x86-64 type=$type interp=none needed=none symtab=none"
echo "RELEASE_RECORD | release | build=$build bytes=$bytes limit=3000000 sizeTarget=$target target=x86_64-unknown-linux-musl"
