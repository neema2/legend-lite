import sys,glob,os,re,xml.etree.ElementTree as ET
H='/tmp/claude-0/s/698947322181/scratchpad/honest'
def fails(d):
    out={}
    for f in glob.glob(d+'/*.xml'):
        for tc in ET.parse(f).getroot().iter('testcase'):
            for k in ('failure','error'):
                e=tc.find(k)
                if e is not None:
                    m=(e.get('message') or e.text or '').replace('\n',' ').replace('\t',' ')
                    out[tc.get('name')]=m[:300]
    return out
base=fails(H+'/pcta_base')
for sw in ['t4_true','t5_trim','t5_null','t5_decimal']:
    f=fails(H+'/pcta_honest_'+sw)
    for n,m in sorted(f.items()):
        if n not in base: print('\t'.join(['pct_duckdb','T'+sw[1]+('' if sw=='t4_true' else '-'+sw[3:]),n,m]))
