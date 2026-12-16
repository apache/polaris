### Breaking changes

- Rotating a principal's own credentials now requires `PRINCIPAL_ROLE:ALL` on
  the calling token.

### Upgrade notes

- Callers that rotate their own credentials must use a token with
  `PRINCIPAL_ROLE:ALL`, or have the `PRINCIPAL_ROTATE_CREDENTIALS` privilege.
