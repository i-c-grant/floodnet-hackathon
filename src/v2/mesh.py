"""Elevation grid for the 3D terrain: fine over the city, coarse around it."""
import numpy as np,gzip,base64,json,re
from scipy.ndimage import gaussian_filter as gf,map_coordinates as mc
c=np.load('raw/terr/city.npz');w=np.load('raw/terr/wide.npz')
C=c['a'].copy();C[C<-30]=0;C=np.clip(C,0,900);C=gf(C,3.0);Wd=gf(np.clip(w['a'],0,900),1.2)
N=2**13*256; cx0,cy0=int(c['x0'])*256,int(c['y0'])*256; wx0,wy0=int(w['x0'])*2048,int(w['y0'])*2048; S=3840; WS=2304*8
def axis(c0,w0):
    return np.concatenate([np.linspace(w0,c0,61)[:-1],np.linspace(c0,c0+S,481),np.linspace(c0+S,w0+WS,61)[1:]])
X,Y=axis(cx0,wx0),axis(cy0,wy0); GX,GY=np.meshgrid(X,Y)
zw=mc(Wd,[(GY-wy0)/8-.5,(GX-wx0)/8-.5],order=1,mode='nearest'); zc=mc(C,[GY-cy0-.5,GX-cx0-.5],order=1,mode='nearest')
d=np.minimum(np.minimum(GX-cx0,cx0+S-GX),np.minimum(GY-cy0,cy0+S-GY)); a=np.clip(d/300,0,1);a=a*a*(3-2*a); Z=zw*(1-a)+zc*a
Z=np.where(Z>130,90+(Z-130)*.2,np.where(Z>50,50+(Z-50)*.5,Z))  # ease off the tallest hills
r=np.minimum(np.minimum(GX-wx0,wx0+WS-GX),np.minimum(GY-wy0,wy0+WS-GY))/WS; Z*=np.clip(r/.12,0,1)
q=(Z*10).round().astype('<u2'); dq=np.diff(q.astype('i4'),axis=1,prepend=0).astype('<i2')
o=dict(x=[round(float(v)/N*512,6) for v in X],y=[round(512-float(v)/N*512,6) for v in Y],n0=60,n1=540,gz=base64.b64encode(gzip.compress(dq.tobytes(),9)).decode())
json.dump(o,open('raw/mesh.json','w'),separators=(',',':')); print(Z.shape,Z.max(),len(o['gz']))
