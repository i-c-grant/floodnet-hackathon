#!/usr/bin/env bash
# Rebuild docs/v2/storm-data.js and low-data.js. Downloads public data; needs Python 3 and requirements.txt.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd); repo=$(cd "$here/../.." && pwd); py=${PYTHON:-python3}
work="$repo/output/v2"; mkdir -p "$work"/raw/{mrms,terr,ov} "$work/site"; cd "$work"
city="-74.30 40.47 -73.66 40.94"
$py "$here/extract.py" "$repo/docs/index.html"
curl -fsSL -o raw/boroughs.geojson https://raw.githubusercontent.com/dwillis/nyc-maps/master/boroughs.geojson
$py "$here/mrms.py"; $py "$here/vil.py"; $py "$here/terr.py"
$py "$here/ov.py" transportation segment class,subtype $city raw/ov/seg.parquet
$py "$here/ov.py" base water class,subtype $city raw/ov/water.parquet
$py "$here/ov.py" base land_use class,subtype $city raw/ov/landuse.parquet
$py "$here/ov.py" base water class,subtype -75.3 39.6 -72.6 41.7 raw/ov/water_wide.parquet
$py "$here/bake.py" wide; $py "$here/bake.py" city; $py "$here/mesh.py"; $py "$here/pack.py"
$py "$here/low.py"
cp site/storm-data.js site/low-data.js "$repo/docs/v2/"
"$here/stamp.sh"
