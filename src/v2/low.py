"""Low-ground overlays for docs/v2/low-data.js: land near sea level, and bowls that water can't run out of."""
import io,json,heapq,base64,urllib.request as U,numpy as np,numba as nb,shapely,shapely.geometry as G
from PIL import Image,ImageDraw
from scipy.ndimage import gaussian_filter as gf,label
from concurrent.futures import ThreadPoolExecutor
from geo import px,polys,water
FT,CELL=3.28084,7.24   # feet per meter, meters per zoom 14 pixel here
c=np.load('raw/terr/city.npz');x0,y0,n=int(c['x0'])*2,int(c['y0'])*2,c['a'].shape[0]*2
def tile(q):
    for left in range(3,-1,-1):
        try: return q,np.array(Image.open(io.BytesIO(U.urlopen(f'https://elevation-tiles-prod.s3.amazonaws.com/terrarium/14/{x0+q[0]}/{y0+q[1]}.png',timeout=20).read())).convert('RGB')).astype('f4')
        except OSError:
            if not left: raise
A=np.zeros((n,n),'f4')
with ThreadPoolExecutor(24) as ex:
    for (x,y),t in ex.map(tile,[(x,y) for x in range(n//256) for y in range(n//256)]): A[y*256:y*256+256,x*256:x*256+256]=t[...,0]*256+t[...,1]+t[...,2]/256-32768
A=gf(np.clip(A,0,900),.8)
W=np.asarray(water('raw/ov/water.parquet',lambda c:px(c,14,x0,y0,1),(n,n),2e-8))>0
L,_=label(W);size=np.bincount(L.ravel());big=size>40000;big[0]=False
sea=(big&(np.bincount(L.ravel(),A.ravel())/np.maximum(size,1)<2))[L]   # large water bodies near sea level

@nb.njit
def fill(A,sea):
    """Priority flood: raise every cell to the lowest level at which it drains to the sea or the grid edge."""
    h,w=A.shape;F=A.copy();done=sea.copy();q=[(nb.float32(0),nb.int64(0))];q.pop();st=[nb.int64(0)];st.pop()
    for i in range(h*w):
        y,x=divmod(i,w);edge=False
        if sea[y,x]:
            for a in range(max(0,y-1),min(h,y+2)):
                for b in range(max(0,x-1),min(w,x+2)):
                    if not sea[a,b]: edge=True
        elif y==0 or x==0 or y==h-1 or x==w-1: done[y,x]=edge=True
        if edge: q.append((F[y,x],i))
    heapq.heapify(q)
    while q or st:
        i=st.pop() if st else heapq.heappop(q)[1]
        y,x=divmod(i,w);v=F[y,x]
        for a in range(max(0,y-1),min(h,y+2)):
            for b in range(max(0,x-1),min(w,x+2)):
                if done[a,b]: continue
                done[a,b]=True
                if F[a,b]<=v: F[a,b]=v;st.append(a*w+b)
                else: heapq.heappush(q,(F[a,b],a*w+b))
    return F

N=Image.new('L',(n,n),0);D=ImageDraw.Draw(N)
for f in json.load(open('raw/boroughs.geojson'))['features']: polys(D,shapely.make_valid(G.shape(f['geometry'])),lambda c:px(c,14,x0,y0,1),255)
city=(np.asarray(N)>0)&~W
deep=np.where(city,(fill(A,sea)-A)*FT,0);L,_=label(deep>=1);keep=np.bincount(L.ravel())*CELL**2>=2500;keep[0]=False;deep=np.where(keep[L],deep,0)
def tex(a,rgb,name):   # one color, strength in the alpha channel
    o=np.empty((n//2,n//2,4),'u1');o[...,:3]=rgb;o[...,3]=np.asarray(Image.fromarray(a.astype('u1')).resize((n//2,n//2),Image.BOX));b=io.BytesIO();Image.fromarray(o).save(b,'WEBP',lossless=True,exact=True,method=2)
    return f"STORM.{name}='data:image/webp;base64,{base64.b64encode(b.getvalue()).decode()}';\n"
el=A*FT
low=np.where(city,np.select([el<5,el<10,el<20],[165,110,52],0),0);bowl=np.select([deep>=6,deep>=3,deep>=1],[235,175,115],0)
open('site/low-data.js','w').write('// Generated low-ground overlays. See the methodology panel.\n'+tex(low,(38,190,98),'low')+tex(bowl,(255,62,165),'bowl'))
print('share of city in bowls %.1f%%, under 10 ft %.1f%%'%((deep>=1)[city].mean()*100,(el<10)[city].mean()*100))
