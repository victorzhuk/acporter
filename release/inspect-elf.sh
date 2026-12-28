#!/bin/sh
# Inspects one stripped executable and prints its release record: ELF64,
# x86-64, no interpreter, no shared object dependencies, no symbol table,
# and the stripped size against the 3,500,000 byte target.
# usage: inspect-elf.sh BINARY
set -eu
LC_ALL=C
export LC_ALL
exe=${1:?usage: inspect-elf.sh BINARY}
header=$(readelf -h "$exe") || { echo "$exe: readelf -h failed" >&2; exit 1; }
type=$(printf '%s\n' "$header" | sed -n 's/^ *Type: *\([A-Z]*\).*/\1/p')
printf '%s\n' "$header" | grep -Eq '^ *Class: *ELF64$' || { echo "$exe: not ELF64" >&2; exit 1; }
printf '%s\n' "$header" | grep -Eq '^ *Machine: *Advanced Micro Devices X86-64$' || { echo "$exe: not x86-64" >&2; exit 1; }
case "$type" in EXEC|DYN) ;; *) echo "$exe: type $type is not an executable" >&2; exit 1 ;; esac
program=$(readelf -lW "$exe") || { echo "$exe: readelf -lW failed" >&2; exit 1; }
if printf '%s\n' "$program" | grep -Eq '^ *INTERP '; then echo "$exe: has a dynamic interpreter" >&2; exit 1; fi
dynamic=$(readelf -dW "$exe" 2>/dev/null) || { echo "$exe: readelf -dW failed" >&2; exit 1; }
if printf '%s\n' "$dynamic" | grep -Eq '\(NEEDED\)'; then echo "$exe: needs shared objects" >&2; exit 1; fi
sections=$(readelf -SW "$exe") || { echo "$exe: readelf -SW failed" >&2; exit 1; }
if printf '%s\n' "$sections" | grep -Eq '\.symtab +'; then echo "$exe: has a symbol table" >&2; exit 1; fi
bytes=$(stat -c %s "$exe")
if [ "$bytes" -lt 3500000 ]; then target=met; else target=missed; fi
build=$("$exe" --version) || { echo "$exe: --version failed" >&2; exit 1; }
build=${build#acporter }
echo "RELEASE_RECORD | elf | target=x86_64-unknown-linux-musl class=ELF64 machine=x86-64 type=$type interp=none needed=none symtab=none"
echo "RELEASE_RECORD | release | build=$build bytes=$bytes limit=3500000 sizeTarget=$target target=x86_64-unknown-linux-musl"
