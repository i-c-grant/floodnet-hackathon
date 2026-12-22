"""Elevation tiles (AWS Terrain Tiles) for the region and the city."""
import math,io,sys,urllib.request as U,numpy as np
from PIL import Image
from concurrent.futures import ThreadPoolExecutor
def go(z,w,s,e,n,out):
    X=lambda l:(l+180)/360*2**z; Y=lambda a:(1-math.asinh(math.tan(math.radians(a)))/math.pi)/2*2**z
    x0,x1,y0,y1=int(X(w)),int(X(e)),int(Y(n)),int(Y(s))
    def g(q): return q,np.array(Image.open(io.BytesIO(U.urlopen(f'https://elevation-tiles-prod.s3.amazonaws.com/terrarium/{z}/{q[0]}/{q[1]}.png').read())).convert('RGB')).astype('f4')
    A=np.zeros(((y1-y0+1)*256,(x1-x0+1)*256),'f4')
    with ThreadPoolExecutor(24) as ex:
        for (x,y),t in ex.map(g,[(x,y) for x in range(x0,x1+1) for y in range(y0,y1+1)]): A[(y-y0)*256:(y-y0+1)*256,(x-x0)*256:(x-x0+1)*256]=t[...,0]*256+t[...,1]+t[...,2]/256-32768
    np.savez_compressed(out,a=A,z=z,x0=x0,y0=y0); print(out,A.shape,A.min(),A.max())
go(10,-75.3,39.6,-72.6,41.7,'raw/terr/wide.npz'); go(13,-74.30,40.47,-73.66,40.94,'raw/terr/city.npz')
