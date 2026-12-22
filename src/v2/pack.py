"""Combine everything into docs/v2/storm-data.js."""
import json,re,base64,gzip,numpy as np,shapely,shapely.geometry as G
from datetime import datetime,timezone
d=json.load(open('data.json'));B=json.load(open('raw/boroughs.geojson'))
U=shapely.union_all([shapely.make_valid(G.shape(f['geometry'])) for f in B['features']])
m=shapely.contains_xy(U,*np.meshgrid(-74.895+.01*np.arange(180),41.395-.01*np.arange(150)))   # MRMS cells inside the city
ms=lambda t:int(datetime.strptime(str(t),'%Y%m%d-%H%M%S').replace(tzinfo=timezone.utc).timestamp()*1000)
b=lambda x:base64.b64encode(x).decode()
S0,S1=d['STORM_START_MS'],d['STORM_END_MS']
V=np.load('raw/mrms/VIL.npz');q=(np.clip(V['v'],0,15.9)*16).round().astype('u1')
Q=np.load('raw/mrms/RadarOnly_QPE_15M_00.00.npz');qt=np.array([ms(t) for t in Q['t']]);k=(qt>S0)&(qt<=S1);qv=np.maximum(Q['v'][k],0)/25.4;qt=qt[k]
S=[]
for s in d['SENSOR_LOCS']:
    i=round((s['lon']+74.895)/.01);j=round((41.395-s['lat'])/.01)
    f=d['FLOOD_SERIES'].get(s['id'],[]);o=[]
    n=re.sub(r'^\s*[A-Z]{1,2}\s*-\s*','',s['name']);n=re.sub(r'\s*/\s*',' / ',n).strip()
    S.append(dict(n=n,b=s['borough'],p=[round(s['lon'],5),round(s['lat'],5)],f=[[round((a-S0)/1000),round(x,2)] for a,x in f],r=[round(float(x),2) for x in qv[:,j,i].cumsum()]))
C=sorted(d['COMPLAINTS'],key=lambda c:c['created_ms']);D=sorted({c['descriptor'] for c in C})
A=np.load('raw/mrms/FLASH_QPE_ARI01H_00.00.npz');a=np.where(m,A['v'],-1);w=np.unravel_index(a.argmax(),a.shape);print('ARI max in city',a.max(),A['t'][w[0]],'lat/lon',41.395-.01*w[1],-74.895+.01*w[2]);print('rain total',qv[:,m].mean(1).sum(),qv[:,m].sum(0).max())
o=dict(start=S0,end=S1,maxDepth=d['MAX_DEPTH'],sensors=S,kinds=D,calls=[[round(c['lon'],5),round(c['lat'],5),D.index(c['descriptor']),round((c['created_ms']-S0)/1000)] for c in C],
 rain=[[int((t-S0)/1000),round(float(x),4)] for t,x in zip(qt,qv[:,m].mean(1))],
 vil=dict(w=180,h=150,t=[round((ms(t)-S0)/1000) for t in V['t']],gz=b(gzip.compress(q.tobytes(),9))),
 mesh=json.load(open('raw/mesh.json')),baseCity='data:image/webp;base64,'+b(open('site/base-city.webp','rb').read()),baseWide='data:image/webp;base64,'+b(open('site/base-wide.webp','rb').read()))
open('site/storm-data.js','w').write('// Generated data for the Oct 30, 2025 storm map. See the methodology panel for sources.\nwindow.STORM = '+json.dumps(o,separators=(',',':'))+';\n')
print({k:len(json.dumps(x)) for k,x in o.items()})
# check against embedded VIL png orientation
import io;from PIL import Image
f=[x for x in d['MRMS_FRAMES'] if x['png_b64']][22];P=np.asarray(Image.open(io.BytesIO(base64.b64decode(f['png_b64']))));vt=np.array([ms(t) for t in V['t']]);g=V['v'][abs(vt-f['t_ms']).argmin()];n=np.where(g<4,0,np.clip((g-4)/11,0,1)*.85*255);print('corr with embedded radar',np.corrcoef(P[...,3].ravel(),n.ravel())[0,1])
