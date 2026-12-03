#!/usr/bin/env bash
# Every scenario in spec/ has a test named after its id, and no required test
# is skipped.
set -euo pipefail
cd "$(dirname "$0")/.."

missing=0
for id in $(grep -ho '@[A-Z][0-9]\+' spec/*.feature | tr -d '@' | sort -u); do
  if ! grep -rqE "func Test[A-Za-z]*_${id}_" --include='*_test.go' .; then
    echo "scenario @${id} has no test (want func Test<Area>_${id}_...)"
    missing=1
  fi
done
if grep -rnE 't\.Skip\(|t\.SkipNow\(' --include='*_test.go' .; then
  echo "required tests must not be skipped"
  missing=1
fi
exit $missing
