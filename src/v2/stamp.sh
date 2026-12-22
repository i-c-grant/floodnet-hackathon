#!/usr/bin/env bash
# Tag each script URL in docs/v2/index.html with a hash of the file, so browsers never mix old and new files.
set -euo pipefail
cd "$(dirname "$0")/../../docs/v2"
for f in storm-data.js low-data.js app.js; do
  h=$(git hash-object "$f" | cut -c1-10)
  sed -i.bak -E "s#src=\"$f(\?v=[0-9a-f]+)?\"#src=\"$f?v=$h\"#" index.html
  grep -q "src=\"$f?v=$h\"" index.html
done
rm -f index.html.bak
