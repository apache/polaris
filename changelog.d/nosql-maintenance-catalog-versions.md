### Fixes

- NoSQL maintenance now retains every catalog object that a retained commit of the catalogs history
  references. Previously, it only retained the newest object of each catalog, so with a
  `catalogs-history-retain` rule that keeps older commits, those commits could reference catalog
  objects that maintenance had purged.
