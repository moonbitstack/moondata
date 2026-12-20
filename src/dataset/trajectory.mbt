///|
/// Single environment or multi-turn agent interaction step.
#derive(Eq, Debug)
pub(all) struct Transition {
  obs : Array[Double]
  action : Array[Double]
  reward : Double
  logprob : Double
  terminated : Bool
  truncated : Bool
}

///|
pub fn Transition::new(
  obs : Array[Double],
  action : Array[Double],
  reward : Double,
  logprob~ : Double = 0.0,
  terminated~ : Bool = false,
  truncated~ : Bool = false,
) -> Transition {
  {
    obs: obs.copy(),
    action: action.copy(),
    reward,
    logprob,
    terminated,
    truncated,
  }
}

///|
/// Chosen/rejected preference pair used by DPO/ORPO/KTO and trajectory tuning.
#derive(Eq, Debug)
pub(all) struct PreferencePair {
  prompt : String
  chosen : String
  rejected : String
  margin : Double
}

///|
pub fn PreferencePair::new(
  prompt : String,
  chosen : String,
  rejected : String,
  margin~ : Double = 0.0,
) -> PreferencePair {
  { prompt, chosen, rejected, margin, }
}

///|
/// Variable-length episode & preference dataset shared across `moonrl`, `moondl`, and `moonkoog/tune`.
pub struct TrajectoryDataset {
  episode_offsets : Array[Int32]
  transitions : Array[Transition]
  preferences : Array[PreferencePair]
  fp : String
}

///|
pub fn TrajectoryDataset::new(
  episodes : Array[Array[Transition]],
  preferences~ : Array[PreferencePair] = [],
) -> TrajectoryDataset {
  let offsets : Array[Int32] = [0]
  let flat : Array[Transition] = []
  let h = Hasher::new()
  h.write_string("trajectory")
  h.write_i32(episodes.length())
  for ep in episodes {
    for tr in ep {
      flat.push(tr)
    }
    offsets.push(flat.length())
    h.write_i32(ep.length())
  }
  let prefs = preferences.copy()
  h.write_i32(prefs.length())
  {
    episode_offsets: offsets,
    transitions: flat,
    preferences: prefs,
    fp: h.finish(),
  }
}

///|
pub fn TrajectoryDataset::episode_count(self : TrajectoryDataset) -> Int32 {
  self.episode_offsets.length() - 1
}

///|
pub fn TrajectoryDataset::transition_count(self : TrajectoryDataset) -> Int32 {
  self.transitions.length()
}

///|
pub fn TrajectoryDataset::preferences(
  self : TrajectoryDataset,
) -> Array[PreferencePair] {
  self.preferences.copy()
}

///|
pub fn TrajectoryDataset::episode_lengths(
  self : TrajectoryDataset,
) -> Array[Int32] {
  let n = self.episode_count()
  let out : Array[Int32] = Array(capacity=n)
  for i = 0; i < n; i = i + 1 {
    out.push(self.episode_offsets[i + 1] - self.episode_offsets[i])
  }
  out
}

///|
#alias("_[_]")
pub fn TrajectoryDataset::episode(
  self : TrajectoryDataset,
  index : Int32,
) -> Array[Transition] raise @col.Refused {
  let n = self.episode_count()
  if index < 0 || index >= n {
    raise @col.Malformed("episode index \{index} out of bounds [0, \{n})")
  }
  let start = self.episode_offsets[index]
  let end = self.episode_offsets[index + 1]
  let out : Array[Transition] = Array(capacity=end - start)
  for i = start; i < end; i = i + 1 {
    out.push(self.transitions[i])
  }
  out
}

///|
/// Convert flat per-step rewards into a ragged `moonvec/ragged.Ragged` carrier grouped by episode.
pub fn TrajectoryDataset::ragged_rewards(
  self : TrajectoryDataset,
) -> @ragged.Ragged raise @col.Refused {
  let rows : Array[Array[Double]] = []
  let n = self.episode_count()
  for i = 0; i < n; i = i + 1 {
    let start = self.episode_offsets[i]
    let end = self.episode_offsets[i + 1]
    let r : Array[Double] = Array(capacity=end - start)
    for j = start; j < end; j = j + 1 {
      r.push(self.transitions[j].reward)
    }
    rows.push(r)
  }
  @ragged.Ragged::from_rows(rows) catch {
    err => raise @col.Broken("failed to build ragged rewards: \{err.message()}")
  }
}

///|
/// Extract fixed-size contiguous sliding windows within each episode (never crossing episode bounds).
pub fn TrajectoryDataset::window_slices(
  self : TrajectoryDataset,
  size~ : Int32,
  stride~ : Int32 = 1,
) -> Array[Array[Transition]] raise @col.Refused {
  if size <= 0 || stride <= 0 {
    raise @col.Malformed("window size and stride must be positive")
  }
  let out : Array[Array[Transition]] = []
  let n = self.episode_count()
  for i = 0; i < n; i = i + 1 {
    let start = self.episode_offsets[i]
    let end = self.episode_offsets[i + 1]
    let mut pos = start
    while pos + size <= end {
      let win : Array[Transition] = Array(capacity=size)
      for j = pos; j < pos + size; j = j + 1 {
        win.push(self.transitions[j])
      }
      out.push(win)
      pos = pos + stride
    }
  }
  out
}

///|
pub fn TrajectoryDataset::as_dataset(
  self : TrajectoryDataset,
) -> Dataset[Array[Transition]] {
  {
    len: self.episode_count(),
    getter: index => self.episode(index),
    fp: self.fp,
  }
}
