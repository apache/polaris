### Fixes

- NoSQL persistence no longer fails writes, such as table commits, with an
  `ArrayIndexOutOfBoundsException` when `polaris.persistence.reference-previous-head-count` is set
  to `1`.
