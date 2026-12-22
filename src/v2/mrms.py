"""NOAA MRMS rainfall (15 min) and FLASH rarity grids for the storm, clipped to the map."""
import sys,os,gzip,re,urllib.request as U,numpy as np,eccodes as ec
from concurrent.futures import ProcessPoolExecutor,ThreadPoolExecutor
S='https://noaa-mrms-pds.s3.amazonaws.com/'
def ls(p,d): return re.findall('<Key>([^<]*)',U.urlopen(S+f'?list-type=2&prefix=CONUS/{p}/{d}/').read().decode())
def get(k): return k,U.urlopen(S+k).read()
def dec(a):
    k,b=a; h=ec.codes_new_from_message(gzip.decompress(b))
    ni,nj=ec.codes_get(h,'Ni'),ec.codes_get(h,'Nj'); la=ec.codes_get(h,'latitudeOfFirstGridPointInDegrees'); lo=ec.codes_get(h,'longitudeOfFirstGridPointInDegrees')
    dx=ec.codes_get(h,'iDirectionIncrementInDegrees'); v=ec.codes_get_values(h).reshape(nj,ni); ec.codes_release(h)
    if lo>180: lo-=360
    # crop W-74.9 E-73.1 S39.9 N41.4 ; cell centres
    j0=round((la-41.4)/dx+.5);i0=round((-74.9-lo)/dx+.5);n=round(1.5/dx);m=round(1.8/dx)
    return re.search(r'(\d{8}-\d{6})',k).group(1),v[j0:j0+n,i0:i0+m].astype('f4'),(la-j0*dx,lo+i0*dx,dx)
if __name__=='__main__':
    for p,step in [('RadarOnly_QPE_15M_00.00',1),('FLASH_QPE_ARI01H_00.00',5)]:
        ks=[k for d in('20251030','20251031') for k in ls(p,d)]
        t=lambda k:re.search(r'(\d{8}-\d{6})',k).group(1)
        ks=[k for k in ks if '20251030-173000'<=t(k)<='20251031-040000'][::step]
        with ThreadPoolExecutor(12) as a, ProcessPoolExecutor(3) as b: R=list(b.map(dec,a.map(get,ks)))
        np.savez_compressed(f'raw/mrms/{p}.npz',t=[r[0] for r in R],v=np.stack([r[1] for r in R]),o=R[0][2]); v=np.stack([r[1] for r in R]); print(p,len(R),R[0][2],v.shape,v.min(),v.max(),flush=True)
