import pathlib,struct,sys,unittest
sys.path.insert(0,str(pathlib.Path(__file__).resolve().parent.parent))
from bulk_finish import decode_finish,game_margin_metres

class FinishDecoderTests(unittest.TestCase):
 def fixture(self):
  times=b''.join((1000000+1000*i).to_bytes(3,'little') for i in range(9))
  gaps=struct.pack('<9f',0,*([.1]*8));packed=sum((i%4)<<(2*i) for i in range(9)).to_bytes(3,'little')
  hp=struct.pack('<9H',*range(9));return times,gaps,packed,hp,hp,bytes(range(9))
 def test_compact_format_four(self):
  result=decode_finish(*self.fixture(),'finish_time_differences')
  self.assertEqual(result['times'][1],100.1);self.assertEqual(result['spurts'],(1,2,4,8,1,2,4,8,1))
  self.assertEqual(result['finalHp'],tuple(range(9)));self.assertIsNone(result['legacySpatialGapsMetres'])
 def test_legacy_units_stay_separate(self):
  floats=struct.pack('<9f',*range(9));codes=bytes((1,)*9)
  result=decode_finish(floats,floats,codes,floats,floats,bytes(range(9)),'finish_distances')
  self.assertEqual(result['version'],3);self.assertIsNone(result['timeDifferencesSeconds'])
 def test_mixed_encodings_are_rejected(self):
  with self.assertRaises(ValueError):decode_finish(*self.fixture(),'finish_distances')
 def test_spurt_padding_is_checked(self):
  fixture=list(self.fixture());fixture[2]=fixture[2][:2]+bytes((0xfc,))
  with self.assertRaisesRegex(ValueError,'padding'):decode_finish(*fixture,'finish_time_differences')
 def test_margin_conversion(self):
  self.assertAlmostEqual(game_margin_metres(.1),1.5)

if __name__=='__main__':unittest.main()
