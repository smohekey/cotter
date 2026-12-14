@0xd3adb33f12345678;

struct Nested {
  x @0 :UInt32;
  y @1 :Text;
}

enum Color {
  red @0;
  green @1;
  blue @2;
}

struct Packed {
  boolA @0 :Bool;
  u8A @1 :UInt8;
  u16A @2 :UInt16;
  u32A @3 :UInt32;
  u64A @4 :UInt64;
  i8A @5 :Int8;
  i16A @6 :Int16;
  i32A @7 :Int32;
  i64A @8 :Int64;
  f32A @9 :Float32;
  f64A @10 :Float64;
  text @11 :Text;
  bytes @12 :Data;
  list @13 :List(UInt32);
  nested @14 :Nested;
  nestedList @15 :List(Nested);
  textList @16 :List(Text);
  boolB @17 :Bool;
  u8B @18 :UInt8;
  color @19 :Color;
  note @20 :Text;
  colors @21 :List(Color);
  bools @22 :List(Bool);
}

struct Ordered {
  a @1 :UInt8;
  b @0 :UInt64;
  c @2 :Bool;
}

struct ManyBools {
  b0 @0 :Bool;
  b1 @1 :Bool;
  b2 @2 :Bool;
  b3 @3 :Bool;
  b4 @4 :Bool;
  b5 @5 :Bool;
  b6 @6 :Bool;
  b7 @7 :Bool;
  b8 @8 :Bool;
  b9 @9 :Bool;
}

struct Linked {
  value @0 :UInt32;
  next @1 :Linked;
}

struct PinnedOptionalText {
  before @0 :UInt16;
  note @1 :Text;
  after @2 :UInt32;
}
