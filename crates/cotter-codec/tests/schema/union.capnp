@0xd3adb33f12345679;

struct Unionish {
  before @0 :UInt16;
  u :union {
    none @1 :Void;
    count @2 :UInt64;
    text @3 :Text;
    pair :group {
      a @4 :UInt16;
      b @5 :Text;
    }
  }
  after @6 :UInt32;
}

struct TwoUnions {
  before @0 :UInt16;
  first :union {
    none @1 :Void;
    value @2 :UInt32;
    text @3 :Text;
  }
  middle @4 :UInt32;
  second :union {
    none2 @5 :Void;
    byte @6 :UInt8;
    blob @7 :Data;
  }
  after @8 :UInt32;
}

struct OrderedUnion {
  before @0 :UInt16;
  u :union {
    none @1 :Void;
    pair :group {
      a @2 :UInt16;
      b @3 :Text;
    }
  }
  after @4 :UInt32;
}

struct Maybe {
  before @0 :UInt16;
  value :union {
    none @1 :Void;
    some @2 :UInt32;
  }
  after @3 :UInt32;
}
