#!/usr/bin/env bash
set -euo pipefail

#################################################
#### Ensure we are in the right path. ###########
#################################################
SCRIPT_DIR="$(cd -- "$(dirname -- "$0")" && pwd)"
cd -- "$SCRIPT_DIR"
#################################################

export LC_ALL="${LC_ALL:-C.UTF-8}"

while IFS= read -r -d '' file; do
    perl -pi -e '
        if ($fence) {
            my $ch = substr($fence, 0, 1);
            my $len = length($fence);
            $fence = "" if /^ {0,3}\Q$ch\E{$len,}[ \t]*$/;
            next;
        }
        if (/^ {0,3}(`{3,}|~{3,})/) {
            $fence = $1;
            next;
        }
        s/　/ /g;
        s/！/!/g;
        s/（/(/g;
        s/）/)/g;
        s/：/: /g;
        s/， */, /g;
        s/。 */. /g;
        s/、 +/、/g;
        s/, +(\S)/, $1/g;
        s/(?<!\.)\. +(\S)/. $1/g;
        s/\t/    /g;
    ' -- "$file"
done < <(
    find .. \
        \( -path "../.git" -o -path "../target" -o -path "../docs/evaluations" -o -path "*/.tmp*" \) -prune \
        -o -type f -name "*.md" -print0
)

cd .. && cargo fmt
