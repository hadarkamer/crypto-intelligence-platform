"""Isolated pause seams plus existing shared lifecycle regression suite."""
import unittest
from unittest.mock import Mock, patch
from approved_alert_contract import moment_ms
from approved_alert_fixtures import BASE, selected_formula_alert, formula_alert
from . import hadar_execution as h
from .experimental_execution_runtime import IsolatedExecutionRuntime

class PauseTests(unittest.TestCase):
    def setUp(self):
        self.worker=object.__new__(h.HadarExecutionRuntime)
        self.worker.venue=Mock()
        self.now=BASE+2000
        self.worker.venue.now.return_value=self.now
        self.li=selected_formula_alert('xrp_liquidity_inverse')
        self.r=formula_alert('r2732')
        self.sol=selected_formula_alert('sol_sff1361')
        self.state={'account_policy':{'recipient':'hadar'},'trades':{},'sources':{}}
        for s in (self.li,self.r,self.sol):
            self.state['sources'][s['occurrence_id']]=dict(source=s,entry_permission='WAITING',cancellation=None)
    def test_scope_both_xrp_only_hadar(self):
        for s in (self.li,self.r):
            self.assertTrue(h._hadar_entry_pause(self.state,s))
            self.assertFalse(h._hadar_entry_pause({'account_policy':{'recipient':'short_account'}},s))
        self.assertFalse(h._hadar_entry_pause(self.state,self.sol))
    def test_new_admission_blocked_before_account_collected(self):
        for s in (self.li,self.r):
            cid=s['occurrence_id']
            with patch.object(IsolatedExecutionRuntime,'_admit',side_effect=AssertionError('blocked')):
                self.assertIsNone(self.worker._admit(self.state,cid,{'entry_accounts':{}},moment_ms(s['approved_at'])+1))
            self.assertEqual(self.state['entry_blocked'][cid],h.HADAR_XRP_PAUSE_REASON)
    def test_prepared_entry_block_and_nonentry_untouched(self):
        cid=self.li['occurrence_id']
        with patch.object(IsolatedExecutionRuntime,'_scoped_entry_block',return_value='baseline') as base:
            self.assertEqual(self.worker._scoped_entry_block(self.state,{'proposal':{'operation':'ENTRY','card_id':cid}},None),h.HADAR_XRP_PAUSE_REASON)
            self.assertEqual(self.worker._scoped_entry_block(self.state,{'proposal':{'operation':'PROTECT','card_id':cid}},None),'baseline')
            self.assertEqual(base.call_count,1)
    def test_existing_trade_management_and_sol_delegate(self):
        cid=self.li['occurrence_id'];self.state['trades'][cid]={}
        sol=self.sol['occurrence_id']
        with patch.object(IsolatedExecutionRuntime,'_admit',return_value=None) as base:
            self.worker._admit(self.state,cid,{'entry_accounts':{}},self.now)
            self.worker._admit(self.state,sol,{'entry_accounts':{sol:{}}},self.now)
            self.assertEqual(base.call_count,2)
        proposal={'card_id':cid,'operation':'PROTECT'}
        self.state['trades'][cid]['rejection_circuit']={}
        with patch.object(IsolatedExecutionRuntime,'_maintain_candidate',return_value=proposal), patch.object(h.HadarExecutionRuntime,'_rejection_key',return_value='x'):
            self.assertEqual(self.worker._maintain_candidate(self.state,{},self.now),proposal)
    def test_transport_refuses_exact_prepared_entry_before_reads_signature_or_budget(self):
        cid=self.li['occurrence_id']; venue=object.__new__(h.HadarVenue)
        venue.owner=Mock();venue.store=Mock();venue.budget=Mock();venue.now=Mock(return_value=self.now)
        request=dict(request_id='a'*64,bucket='b'*64,domain='mainnet',
            proposal={'operation':'ENTRY','card_id':cid},phase='OUTCOME_UNKNOWN',
            attempts=1,nonce=self.now,attempt_at_ms=self.now,prepared_at_ms=self.now)
        state={**self.state,'requests':{request['request_id']:request}}
        venue.store.load.return_value=state
        with patch.object(h,'signed_payload',side_effect=AssertionError('NO_SIGNATURE')) as signer, patch.object(h,'post_exchange',side_effect=AssertionError('NO_NETWORK')) as send, patch.object(venue,'_check_live_lane') as lane:
            with self.assertRaises(h.HadarUnsent) as e:
                venue.send(request)
            self.assertEqual(e.exception.reason,h.HADAR_XRP_PAUSE_REASON)
            self.assertTrue(e.exception.matches(request))
            lane.assert_not_called();signer.assert_not_called();send.assert_not_called()
            venue.budget.acquire.assert_not_called()

    def test_expired_entry_never_reenabled(self):
        cid=self.li['occurrence_id']
        expired=self.now+3600000
        with patch.object(IsolatedExecutionRuntime,'_admit',return_value=None) as base:
            self.worker._admit(self.state,cid,{'entry_accounts':{}},expired)
            base.assert_called_once()

if __name__=='__main__': unittest.main()
