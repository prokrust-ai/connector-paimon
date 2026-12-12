#!/bin/sh
set -eu

input=$1
output=$2
linkage=$3
symbols=${4:-/build-symbols}
name=$(basename "$output")
case "$name" in ''|*[!A-Za-z0-9_-]*) echo 'invalid binary name' >&2; exit 1;; esac
case "$linkage" in static|dynamic) ;; *) echo 'invalid linkage policy' >&2; exit 1;; esac
test -f "$input"
mkdir -p "$symbols" "$(dirname "$output")"
readelf -hW "$input" > "$symbols/$name.elf-header.txt"
readelf -lW "$input" > "$symbols/$name.elf-programs.txt"
readelf -dW "$input" > "$symbols/$name.elf-dynamic.txt"
if [ "$linkage" = static ]; then
    if grep -Eq 'INTERP|Requesting program interpreter' "$symbols/$name.elf-programs.txt" ||
       grep -q '(NEEDED)' "$symbols/$name.elf-dynamic.txt"; then
        echo 'CPU binary unexpectedly depends on a dynamic loader or shared library' >&2
        exit 1
    fi
fi
build_id=$(readelf -nW "$input" | awk '/Build ID:/ { for (i=1; i<NF; i++) if ($i == "ID:") print $(i+1) }')
case "$build_id" in ''|*[!a-f0-9]*) echo 'missing or invalid ELF build ID' >&2; exit 1;; esac
test "${#build_id}" -eq 40
prefix=$(printf '%s' "$build_id" | cut -c 1-2)
suffix=$(printf '%s' "$build_id" | cut -c 3-)
debug_dir="$symbols/.build-id/$prefix"
debug="$debug_dir/$suffix.debug"
mkdir -p "$debug_dir"
objcopy --only-keep-debug "$input" "$debug"
# Keep function symbols and unwind data available to the in-node profiler.
strip --strip-debug -o "$output" "$input"
objcopy --add-gnu-debuglink="$debug" "$output"
readelf -SW "$output" > "$symbols/$name.runtime-sections.txt"
grep -Eq '[[:space:]]\.symtab[[:space:]]' "$symbols/$name.runtime-sections.txt"
grep -Eq '[[:space:]]\.eh_frame[[:space:]]' "$symbols/$name.runtime-sections.txt"
test "$(readelf -nW "$output" | awk '/Build ID:/ { for (i=1; i<NF; i++) if ($i == "ID:") print $(i+1) }')" = "$build_id"
binary_sha=$(sha256sum "$output" | cut -d ' ' -f 1)
debug_sha=$(sha256sum "$debug" | cut -d ' ' -f 1)
binary_size=$(wc -c < "$output" | tr -d ' ')
debug_size=$(wc -c < "$debug" | tr -d ' ')
printf '{"schemaVersion":1,"name":"%s","buildId":"%s","linkage":"%s","binarySha256":"%s","binaryBytes":%s,"debugPath":".build-id/%s/%s.debug","debugSha256":"%s","debugBytes":%s}\n' \
    "$name" "$build_id" "$linkage" "$binary_sha" "$binary_size" "$prefix" "$suffix" "$debug_sha" "$debug_size" \
    > "$symbols/$name.json"
chmod 0555 "$output"
