"""Overture Maps features inside a bounding box, read straight from S3."""
import sys,os,time,pyarrow as pa,pyarrow.fs as fs,pyarrow.parquet as pq,pyarrow.compute as pc
from concurrent.futures import ThreadPoolExecutor
theme,typ,cols,x0,y0,x1,y1,out=sys.argv[1:]; cols=cols.split(',');x0,y0,x1,y1=map(float,(x0,y0,x1,y1))
kw=dict(anonymous=True,region='us-west-2',proxy_options=os.environ.get('HTTPS_PROXY'))
ca=os.environ.get('SSL_CERT_FILE')   # only needed behind a proxy with its own certificate
if ca: kw['tls_ca_file_path']=ca
S=fs.S3FileSystem(**kw)
t=time.time()
fl=[f.path for f in S.get_file_info(fs.FileSelector(f'overturemaps-us-west-2/release/{os.environ.get("OVERTURE_RELEASE","2026-12-16.0")}/theme={theme}/type={typ}')) if f.is_file]
def one(p):
    f=pq.ParquetFile(S.open_input_file(p)); md=f.metadata
    ix={md.schema.column(i).path:i for i in range(md.num_columns)}; g=[]
    for r in range(md.num_row_groups):
        rg=md.row_group(r); s=lambda k:rg.column(ix['bbox.'+k]).statistics
        if s('xmin').min<=x1 and s('xmax').max>=x0 and s('ymin').min<=y1 and s('ymax').max>=y0: g.append(r)
    if not g: return None
    T=f.read_row_groups(g,columns=cols+['bbox','geometry']); b=T['bbox'].combine_chunks()
    m=pc.and_(pc.and_(pc.less_equal(b.field('xmin'),x1),pc.greater_equal(b.field('xmax'),x0)),pc.and_(pc.less_equal(b.field('ymin'),y1),pc.greater_equal(b.field('ymax'),y0)))
    return T.filter(m).drop(['bbox'])
with ThreadPoolExecutor(16) as e: R=[r for r in e.map(one,fl) if r is not None and len(r)]
T=pa.concat_tables(R,promote_options='permissive'); pq.write_table(T,out); print(typ,len(fl),len(T),round(time.time()-t))
