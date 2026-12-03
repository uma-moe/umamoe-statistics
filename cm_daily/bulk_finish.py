"""Read legacy format-3 and compact format-4 bulk results without mixing units."""
import math,struct

def floats(blob):
 if not isinstance(blob,bytes) or len(blob)!=36:raise ValueError('Expected nine f32 values')
 values=struct.unpack('<9f',blob)
 if not all(math.isfinite(v) and v>=0 for v in values):raise ValueError('Nonfinite/negative result')
 return values

def decode_finish(times,gaps,decisions,hp,deficit,order,gap_column):
 if not isinstance(order,bytes) or sorted(order)!=list(range(9)):raise ValueError('Invalid finish order')
 values=(times,gaps,decisions,hp,deficit)
 if not all(isinstance(v,bytes) for v in values):raise ValueError('Missing finish measurements')
 sizes=tuple(map(len,values))
 if gap_column=='finish_time_differences' and sizes==(27,36,3,18,18):
  if decisions[2]&0xfc:raise ValueError('Nonzero spurt padding')
  decoded_times=tuple(int.from_bytes(times[3*i:3*i+3],'little')/10000 for i in range(9))
  spurts=tuple(1<<((decisions[i//4]>>(2*(i%4)))&3) for i in range(9))
  decoded_hp=struct.unpack('<9H',hp);decoded_deficit=struct.unpack('<9H',deficit)
  differences=floats(gaps);legacy=None;version=4
 elif gap_column=='finish_distances' and sizes==(36,36,9,36,36):
  if any(v not in (1,2,4,8) for v in decisions):raise ValueError('Invalid spurt code')
  decoded_times=floats(times);spurts=tuple(decisions);decoded_hp=floats(hp);decoded_deficit=floats(deficit)
  differences=None;legacy=floats(gaps);version=3
 else:raise ValueError('Inconsistent result encoding/column names')
 if (differences if version==4 else legacy)[order[0]]!=0:raise ValueError('Nonzero winner gap')
 if any(decoded_times[order[i]]>decoded_times[order[i+1]] for i in range(8)):raise ValueError('Times disagree with placing')
 return {'version':version,'times':decoded_times,'timeDifferencesSeconds':differences,'legacySpatialGapsMetres':legacy,'spurts':spurts,'finalHp':decoded_hp,'hpDeficit':decoded_deficit}

def game_margin_metres(difference_seconds):
 # Keep the client's f32 multiply; classification thresholds are a separate concern.
 return struct.unpack('<f',struct.pack('<f',difference_seconds*15.0))[0]
