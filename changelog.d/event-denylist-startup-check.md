### Upgrade notes

- If event listeners are enabled, Polaris no longer starts with an unknown attribute name in
  `polaris.event-listener.denylisted-attributes`. Before, it started and then delivered no events to
  the built-in listeners. Check the names in this setting before the upgrade.

### Fixes

- `polaris.event-listener.denylisted-attributes` now ignores whitespace around the names, such as a
  space after a comma. Before, this stopped the delivery of events.
- `catalog_name` in `polaris.event-listener.denylisted-attributes` now also removes this attribute
  from the events for created, loaded and updated catalogs.
