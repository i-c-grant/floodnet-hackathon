"""Every radar VIL frame (about 2 minutes apart); same product as src/query_mrms.py."""
import re,numpy as np,time
from mrms import *
def main():

    ks=[k for d in('20251030','20251031') for k in ls('LVL3_HighResVIL_00.50',d)]
    t=lambda k:re.search(r'(\d{8}-\d{6})',k).group(1)
    ks=[k for k in ks if '20251030-172800'<=t(k)<='20251031-030200']
    with ThreadPoolExecutor(16) as a, ProcessPoolExecutor(4) as b: R=list(b.map(dec,a.map(get,ks),chunksize=4))
    np.savez_compressed('raw/mrms/VIL.npz',t=[r[0] for r in R],v=np.stack([r[1] for r in R])); print(len(R),R[0][2],R[0][1].shape,max(r[1].max() for r in R))
if __name__=='__main__': main()
