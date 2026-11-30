"""Deterministic boundaries for the live gate, independent of timed results."""
from dataclasses import replace
import gzip
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"src"))
from adaptive_policy import AdmittedReader, Limits, MIB, decide, inspect_span
from evidence import Summary
from managed_history import Instance, Staged
from scale_wal import DEFAULT_WAL_SEGMENT_SIZE as SEGMENT, read_promoted_tail


class AdmissionTests(unittest.TestCase):
    limits = Limits(sql_capacity_qps=200, decode_Bps=256*MIB)

    def route(self,size=160,cold=0,**params):
        return decide(params.get("limits",self.limits),params.get("rate",5000),params.get("window",8),
                      params.get("page",True),lambda:{"span_B":size*MIB,"cold_B":cold})["route"]

    def test_all_choices(self):
        self.assertEqual(self.route(320), "wal")
        self.assertEqual(self.route(160,160*MIB),"page")
        self.assertEqual(self.route(4,rate=200),"sql")
        self.assertEqual(self.route(520),"page")
        self.assertEqual(self.route(160,window=.1),"page")

    def test_unknowns_do_not_reach_native(self):
        self.assertEqual(self.route(limits=Limits()),"sql")
        self.assertEqual(self.route(page=None),"sql")
        self.assertEqual(self.route(rate=float("nan")),"sql")
        self.assertEqual(self.route(limits=replace(self.limits,scanner_Bps=0)),"sql")
        calls=[]
        result=decide(self.limits,200,8,True,lambda: calls.append(True))
        self.assertEqual((result["route"],calls),("sql",[]))
        def missing():
            raise OSError("missing segment")
        self.assertEqual(decide(self.limits,5000,8,True,missing)["route"],"sql")

    def test_wrong_span_and_timeout_before_subprocess(self):
        with tempfile.TemporaryDirectory() as p:
            reader=AdmittedReader(Path("native"),None,{"timeline":1,"start":150,"cut":160},0,2,(3,4))
            with patch("scale_wal.subprocess.run") as native:
                for start, end, identifier in [(100,160,2),(150,160,3),(150,164,2)]:
                    with self.assertRaisesRegex(ValueError,"coordinates"):
                        read_promoted_tail(reader,Path(p),timeline=1,start=start,end=end,
                                           system_identifier=identifier)
                native.assert_not_called()

    def test_only_contiguous_managed_prefix_is_surveyed(self):
        from unittest.mock import Mock
        instance=Instance("/test",(1,1),(1,2),1,1,17)
        prefix=Summary(1,90,140,frozenset())
        staged=Staged("o","r",1,100,instance,(prefix,))
        bind={"origin":"o","relation":"r","floor":100,"replay_end":150}
        promotion=dict(origin_tli=1,target_tli=2,replay_end=150,ancestor_end=150,fork_lsn=150)
        cap=Mock(rate=MIB)
        with patch.object(Instance,"verify_local"), patch("adaptive_policy.survey") as survey:
            inspect_span(staged,instance,bind,promotion,cap,self.limits)
            self.assertEqual(survey.call_args.args[1:4],(1,140,150))
            with self.assertRaises(ValueError):
                inspect_span(replace(staged,summaries=(replace(prefix,start=110),)),instance,
                             bind,promotion,cap,self.limits)
            self.assertEqual(survey.call_count,1)


class EvidenceArchiveTests(unittest.TestCase):
    def test_recycled_name_preserves_original_inode(self):
        from adaptive_campaign import save_wal
        with tempfile.TemporaryDirectory() as temp:
            episode=Path(temp)
            wal=episode/"pg_wal"
            wal.mkdir()
            name="000000010000000000000001"
            old=wal/name
            with old.open("wb") as output:
                output.write(b"original")
                output.truncate(SEGMENT)
            info=old.stat()
            renamed=wal/"00000002000000000000000A"
            old.rename(renamed)
            (episode/"wal-conditioning.json").write_text(json.dumps({"segments":[
                {"name":name,"device":info.st_dev,"inode":info.st_ino}]}))
            capture={"floor":SEGMENT+1024,"predecessor":{"start":SEGMENT+900}}
            (episode/"decoded-attempts.json").write_text(json.dumps([{"error":None,"capture":capture}]))
            save_wal(episode,wal,1,SEGMENT+1024,SEGMENT+2048,Path(__file__),7)
            archive=episode/"native-replay"
            self.assertEqual(json.loads((archive/"manifest.json").read_bytes())["retained_names"][name],renamed.name)
            with gzip.open(archive/(name+".gz"),"rb") as stream:
                self.assertEqual(stream.read(8),b"original")
            renamed.unlink()
            with self.assertRaisesRegex(ValueError,"inode unavailable"):
                save_wal(episode,wal,1,SEGMENT+1024,SEGMENT+2048,Path(__file__),7)


if __name__=="__main__":
    unittest.main()
