// mongosh script: run with --eval 'phase="seed"' or 'phase="changes"'.
// seed: documents present before capture starts (snapshot read events).
// changes: one of each change event kind. Pauses let updateLookup in both
// Debezium and mcdc see the same document state.
const g = db.getSiblingDB("golden");
const pause = () => sleep(1500);

// Every BSON type mongosh can write.
const allTypes = (id) => ({
  _id: id,
  i32: NumberInt(42), i64: NumberLong("9007199254740993"), dbl: 1.5, dblWhole: Double(2),
  negZero: -0.0, inf: Infinity, nan: NaN,
  str: "héllo \"q\" <x>  ", empty: "", bool: true, nul: null,
  esc: "emoji 😀 soft\u00ad tab\t nl\n cr\r ctrl\u0001 del\u007f slash/ back\\ nbsp\u00a0 bom\ufeff pua\ue000",
  big: 12345678.5, tiny: 0.0001, huge: 1e21, negd: -3.25e-7,
  oid: ObjectId("65f1c2a1e4b0a1b2c3d4e5f6"),
  date: ISODate("2026-07-03T17:59:45.729Z"), oldDate: ISODate("1960-01-01T00:00:00Z"),
  date720: ISODate("2026-07-03T17:59:00.720Z"), date0: ISODate("2026-07-03T00:00:00Z"), farDate: ISODate("9999-12-31T23:59:59.999Z"),
  bin: BinData(0, "AQID"), uuid: UUID("3b241101-e2bb-4255-8caf-4136c566a962"), binOld: BinData(3, "OyQRAeK7QlWMr0E2xWapYg=="),
  dec: NumberDecimal("1.10"), ts: Timestamp({ t: 1700000000, i: 3 }),
  re: /ab+c/i, code: Code("function () { return 1; }"),
  minK: MinKey(), maxK: MaxKey(),
  arr: [NumberInt(1), "a", { x: NumberLong("2") }, [true]], doc: { a: { b: NumberInt(1) } },
});

if (phase === "seed") {
  g.dropDatabase();
  g.createCollection("lookup");
  g.createCollection("images", { changeStreamPreAndPostImages: { enabled: true } });
  for (const c of ["lookup", "images"]) {
    g[c].insertMany([
      allTypes(NumberInt(1)),
      { _id: "str-id", v: NumberInt(1) },
      { _id: ObjectId("65f1c2a1e4b0a1b2c3d4e5f7"), v: NumberInt(1) },
      { _id: NumberLong("5000000000"), v: NumberInt(1) },
      { _id: { a: NumberInt(1), b: "x" }, v: NumberInt(1) },
      { _id: 2.5, v: NumberInt(1) },
      { _id: Double(3), v: NumberInt(1) },
      { _id: ISODate("2026-07-03T17:59:45.729Z"), v: NumberInt(1) },
      { _id: { n: NumberLong("7"), d: Double(1) }, v: NumberInt(1) },
    ]);
  }
}

if (phase === "changes") {
  for (const c of ["lookup", "images"]) {
    const col = g[c];
    col.insertOne(allTypes(NumberInt(100))); pause();
    col.insertOne({ _id: NumberInt(10), a: NumberInt(1), b: "drop me", arr: [NumberInt(1), NumberInt(2), NumberInt(3)] }); pause();
    col.updateOne({ _id: NumberInt(10) }, { $set: { a: NumberInt(2), "n.x": ISODate("2026-07-03T17:59:45.729Z"), big: NumberLong("9007199254740993") }, $unset: { b: "" } }); pause();
    col.updateOne({ _id: NumberInt(10) }, { $pop: { arr: 1 } }); pause();
    col.updateOne({ _id: NumberInt(10) }, [{ $set: { arr: { $slice: ["$arr", 1] } } }]); pause();
    col.replaceOne({ _id: NumberInt(10) }, { a: "replaced" }); pause();
    col.deleteOne({ _id: NumberInt(10) }); pause();
    col.updateOne({ _id: NumberInt(100) }, { $set: { all: allTypes(NumberInt(0)), big: NumberLong("123") } }); pause();
    col.updateOne({ _id: "str-id" }, { $inc: { v: NumberInt(1) } }); pause();
    col.updateOne({ _id: { a: NumberInt(1), b: "x" } }, { $set: { v: NumberInt(2) } }); pause();
    col.deleteOne({ _id: ObjectId("65f1c2a1e4b0a1b2c3d4e5f7") }); pause();
    const s = db.getMongo().startSession();
    s.withTransaction(() => {
      s.getDatabase("golden")[c].insertOne({ _id: "txn-1", v: NumberInt(1) });
      s.getDatabase("golden")[c].insertOne({ _id: "txn-2", v: NumberInt(1) });
    });
    s.endSession(); pause();
  }
}
