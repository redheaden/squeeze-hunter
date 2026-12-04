import unittest,time
from collections import defaultdict
from engine import Market,evaluate,clusters
from flows import Flow

class TestEngine(unittest.TestCase):
    def data(self,mode):
        now=100000.; hist={}
        for v in ('binance','bybit'):
            rows=[]
            for t in range(-3600,1,30):
                p,u=100.,100000.
                if mode=='price':p=100*(1+(t+3600)/3600*.10)
                if mode=='short':
                    u+=max(0,t+900)*12
                    if t>=-30:p=101. if t==0 else 100.;u-=4000 if t==0 else 0
                if mode=='long':
                    u+=max(0,t+900)*12
                    if t>=-30:p=99. if t==0 else 100.;u-=4000 if t==0 else 0
                rows.append(Market(v,'TESTUSDT',p,u,10000000,-.001 if mode=='short' else .001,now+t))
            hist[v]=rows
        return now,hist,{v:rows[-1] for v,rows in hist.items()}
    def test_oi_not_price(self):
        now,h,c=self.data('price'); r=evaluate('TESTUSDT',c,h,{},now)
        self.assertEqual(len(r),2);self.assertAlmostEqual(r[0]['oi15_pct'],0)
    def test_short_cascade(self):
        now,h,c=self.data('short');r=evaluate('TESTUSDT',c,h,{1:{'delta_ratio':.6,'liquidations_usd':100000}},now)
        self.assertEqual(r[0]['stage'],'CASCADE');self.assertNotEqual(r[1]['stage'],'CASCADE')
    def test_long_cascade(self):
        now,h,c=self.data('long');r=evaluate('TESTUSDT',c,h,{-1:{'delta_ratio':-.6,'liquidations_usd':100000}},now)
        self.assertEqual(r[1]['stage'],'CASCADE')
    def test_missing_venue(self):
        now,h,c=self.data('short');del h['bybit'];self.assertEqual(evaluate('TESTUSDT',c,h,{},now),[])
    def test_no_cluster_without_new_oi(self):
        now,h,c=self.data('price');self.assertEqual(clusters(h,c,1),[])
    def test_cluster_sides(self):
        now,h,c=self.data('short');self.assertTrue(clusters(h,c,1));self.assertTrue(clusters(h,c,-1))
    def test_liq_side_mapping(self):
        flow=Flow();now=time.time();ts=int(now*1000)
        for venue in ('binance','bybit'):flow.online[(venue,'TESTUSDT')]=now-100
        flow.binance({'e':'forceOrder','o':{'s':'TESTUSDT','S':'BUY','p':'100','ap':'100','l':'3','T':ts}})
        flow.bybit({'topic':'allLiquidation.TESTUSDT','data':[{'s':'TESTUSDT','S':'Buy','p':'100','v':'2','T':ts}]})
        r=flow.read('TESTUSDT',now);self.assertEqual(r[1]['liquidations_usd'],300);self.assertEqual(r[-1]['liquidations_usd'],200)
    def test_disconnected_flow_ignored(self):
        flow=Flow();now=time.time();flow.add('bybit','TESTUSDT',now,short=100);self.assertEqual(flow.read('TESTUSDT',now)[1]['liquidations_usd'],0)

if __name__=='__main__':unittest.main()
