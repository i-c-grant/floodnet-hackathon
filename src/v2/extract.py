"""Pull the FloodNet, 311 and radar data back out of the original published map."""
import sys,re,json
h=open(sys.argv[1]).read()
d={}
for k in ['SENSOR_LOCS','FLOOD_SERIES','COMPLAINTS','STORM_START_MS','STORM_END_MS','MAX_DEPTH','MRMS_FRAMES']:
    m=re.search(r'^const '+k+r'\s*=\s*(.*);\s*$',h,re.M); d[k]=json.loads(m.group(1))
json.dump(d,open('data.json','w'))
