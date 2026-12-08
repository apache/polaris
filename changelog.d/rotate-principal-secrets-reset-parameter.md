### Breaking changes

- The `reset` parameter of `PolarisMetaStoreManager.rotatePrincipalSecrets`, declared in
  `PolarisSecretsManager`, is removed. Polaris always set it to `false`; credential resets go
  through `resetPrincipalSecrets` instead.

### Upgrade notes

- Custom implementations of `PolarisMetaStoreManager` must remove the `reset` parameter from their
  `rotatePrincipalSecrets` method. A rotation must still discard the previous secret, and clear the
  marker, when the principal is marked as requiring a credential rotation.
