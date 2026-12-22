"""Map projection and polygon drawing shared by bake.py and low.py."""
import numpy as np,shapely,pyarrow.parquet as pq
from PIL import Image,ImageDraw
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
