"""Bake the shaded terrain, water, parks and streets into two images."""
import numpy as np,shapely,shapely.geometry,json,pyarrow.parquet as pq
from PIL import Image,ImageDraw,ImageFilter
from scipy.ndimage import gaussian_filter as gf
def px(a,z,x0,y0,s):
    n=2**z*256*s; x=(a[:,0]+180)/360*n-x0*256*s; y=(1-np.arcsinh(np.tan(np.radians(a[:,1])))/np.pi)/2*n-y0*256*s
    return np.stack([x,y],1)
def polys(D,g,T,fill):
    for p in shapely.get_parts(g):
        if p.geom_type!='Polygon':continue
        D.polygon([tuple(q) for q in T(shapely.get_coordinates(p.exterior))],fill=fill)
def water(f,T,size,small):
    t=pq.read_table(f,columns=['subtype','geometry']); st=np.array(t['subtype'].to_pylist()); g=shapely.from_wkb(t['geometry'].to_numpy(zero_copy_only=False))
    k=np.isin(st,['ocean','river','water','lake','reservoir','canal','pond','physical'])&(shapely.get_dimensions(g)==2); g=g[k]; a=shapely.area(g); g=g[a>small]; g=g[np.argsort(-shapely.area(g))]
    M=Image.new('L',size,0); D=ImageDraw.Draw(M)
    for q in g:
        for p in shapely.get_parts(q):
            if p.geom_type!='Polygon':continue
            if len(p.interiors)==0: D.polygon([tuple(c) for c in T(shapely.get_coordinates(p.exterior))],fill=255); continue
            L=Image.new('1',size,0);E=ImageDraw.Draw(L);E.polygon([tuple(c) for c in T(shapely.get_coordinates(p.exterior))],fill=1)
            for r in p.interiors:E.polygon([tuple(c) for c in T(shapely.get_coordinates(r))],fill=0)
            M.paste(255,(0,0),L)
    return M
def shade(A,cell,zf):
    gy,gx=np.gradient(gf(A,1.0),cell); gx*=zf;gy*=zf; n=np.sqrt(gx*gx+gy*gy+1); az,al=np.radians(315),np.radians(42)
    return np.clip((np.sin(al)+np.cos(al)*(-gx*np.sin(az)*1+gy*np.cos(az)))/n,0,1)/np.sin(al)
LAND=np.array([39,54,64.]);LOW=np.array([31,47,58.]);SEA=np.array([14,25,34.]);SHORE=np.array([22,40,52.])
def comp(A,W,hs,elevmax):
    e=np.clip(A/elevmax,0,1)[...,None]**.6; land=(LOW*.92+(LAND*1.42-LOW*.92)*e)*np.clip(hs,.35,1.75)[...,None]
    near=np.clip(gf(1-W,14)*1.7,0,1)[...,None]; sea=SEA+(SHORE-SEA)*near
    return land*(1-W[...,None])+sea*W[...,None]
import sys
if sys.argv[1]=='wide':
    d=np.load('raw/terr/wide.npz');A=np.clip(d['a'],-5,900);z,x0,y0=int(d['z']),int(d['x0']),int(d['y0']);h,w=A.shape
    M=water('raw/ov/water_wide.parquet',lambda c:px(c,z,x0,y0,2),(w*2,h*2),2e-6).resize((w,h),Image.BOX); W=np.asarray(M)/255.
    C=comp(A,W,shade(A,116,5),250)
    yy,xx=np.mgrid[0:h,0:w]; r=np.minimum(np.minimum(xx,w-xx)/w,np.minimum(yy,h-yy)/h); a=np.clip(r/.16,0,1);C=C*(1-.28*(1-W))[...,None];a=(a*a*(3-2*a))[...,None]
    Image.fromarray((C*a+SEA*(1-a)).clip(0,255).astype('u1')).save('site/base-wide.webp',quality=84); print('wide',w,h,x0,y0)
else:
    d=np.load('raw/terr/city.npz');A=d['a'].copy();A[(A<-30)]=0;z,x0,y0=int(d['z']),int(d['x0']),int(d['y0']);h,w=A.shape;s=2;T=lambda c:px(c,z,x0,y0,s)
    W=np.asarray(water('raw/ov/water.parquet',T,(w*s,h*s),2e-8).resize((w,h),Image.BOX))/255.
    t=pq.read_table('raw/ov/landuse.parquet',columns=['subtype','class','geometry']);cl=np.array([str(c) for c in t['class'].to_pylist()]);su=np.array([str(c) for c in t['subtype'].to_pylist()]);g=shapely.from_wkb(t['geometry'].to_numpy(zero_copy_only=False))
    k=(np.isin(cl,['park','cemetery','golf_course','nature_reserve','wetland'])|np.isin(su,['park']))&(shapely.get_dimensions(g)==2)
    Pk=Image.new('L',(w*s,h*s),0);D=ImageDraw.Draw(Pk)
    for q in g[k]:polys(D,q,T,255)
    Pk=np.asarray(Pk.resize((w,h),Image.BOX))/255.
    t=pq.read_table('raw/ov/seg.parquet',columns=['class','geometry']);cl=np.array([str(c) for c in t['class'].to_pylist()]);g=shapely.from_wkb(t['geometry'].to_numpy(zero_copy_only=False))
    R=Image.new('L',(w*s,h*s),0);D=ImageDraw.Draw(R)
    for cs,wd,v in [(['residential','unclassified','living_street'],1,85),(['tertiary'],2,110),(['secondary'],2,150),(['primary'],3,205),(['motorway','trunk'],4,255)]:
        for q in g[np.isin(cl,cs)]:
            D.line([tuple(c) for c in T(shapely.get_coordinates(q))],fill=v,width=wd)
    R=np.asarray(R.resize((w,h),Image.BOX))/255.*(1-W*.8)
    C=comp(A,W,shade(A,14.5,4.0),60)
    C=C*(1-.55*(Pk*(1-W))[...,None])+np.array([33,59,58.])*np.clip(shade(A,14.5,4),.4,1.6)[...,None]*.55*(Pk*(1-W))[...,None]
    C+=R[...,None]*np.array([62,80,92.])
    bj=json.load(open('raw/boroughs.geojson'));N=Image.new('L',(w,h),0);D=ImageDraw.Draw(N)
    for f in bj['features']:polys(D,shapely.make_valid(shapely.geometry.shape(f['geometry'])),lambda c:px(c,z,x0,y0,1),255)
    N=gf(np.asarray(N)/255.,2.0); C*=1+((N*1.42+(1-N)*.72)-1)[...,None]*(1-W)[...,None]
    yy,xx=np.mgrid[0:h,0:w];r=np.minimum(np.minimum(xx,w-xx),np.minimum(yy,h-yy));a=(np.clip(r/220,0,1)*255).astype('u1')
    Image.fromarray(np.dstack([C.clip(0,255).astype('u1'),a])).save('site/base-city.webp',quality=82); print('city',w,h,x0,y0)
