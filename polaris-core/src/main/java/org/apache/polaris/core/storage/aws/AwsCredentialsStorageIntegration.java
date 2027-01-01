/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.polaris.core.storage.aws;

import static org.apache.polaris.core.config.FeatureConfiguration.STORAGE_CREDENTIAL_DURATION_SECONDS;
import static org.apache.polaris.core.storage.StorageLocation.trimLeadingSlash;
import static org.apache.polaris.core.storage.aws.AwsSessionNameBuilder.buildSessionName;
import static org.apache.polaris.core.storage.aws.AwsSessionTagsBuilder.buildSessionTags;

import com.google.common.annotations.VisibleForTesting;
import java.net.URI;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.iceberg.exceptions.ServiceFailureException;
import org.apache.iceberg.exceptions.ServiceUnavailableException;
import org.apache.polaris.core.config.FeatureConfiguration;
import org.apache.polaris.core.config.RealmConfig;
import org.apache.polaris.core.storage.CachingStorageIntegration;
import org.apache.polaris.core.storage.CredentialVendingContext;
import org.apache.polaris.core.storage.LocationGrant;
import org.apache.polaris.core.storage.PolarisStorageActions;
import org.apache.polaris.core.storage.StagedCredentialDeadlineException;
import org.apache.polaris.core.storage.StorageAccessConfig;
import org.apache.polaris.core.storage.StorageAccessProperty;
import org.apache.polaris.core.storage.StorageUri;
import org.apache.polaris.core.storage.StorageUtil;
import org.apache.polaris.core.storage.aws.StsClientProvider.StsDestination;
import org.apache.polaris.core.storage.cache.StorageCredentialCacheKey;
import org.apache.polaris.immutables.PolarisImmutable;
import org.immutables.value.Value;
import org.jspecify.annotations.NonNull;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.core.exception.SdkServiceException;
import software.amazon.awssdk.policybuilder.iam.IamConditionOperator;
import software.amazon.awssdk.policybuilder.iam.IamEffect;
import software.amazon.awssdk.policybuilder.iam.IamPolicy;
import software.amazon.awssdk.policybuilder.iam.IamResource;
import software.amazon.awssdk.policybuilder.iam.IamStatement;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest;
import software.amazon.awssdk.services.sts.model.AssumeRoleResponse;
import software.amazon.awssdk.services.sts.model.Tag;

/** Credential vendor that supports generating AWS STS subscoped credentials. */
public class AwsCredentialsStorageIntegration
    extends CachingStorageIntegration<AwsStorageConfigurationInfo> {
  private static final int MIN_STS_SESSION_SECONDS = 900;
  private static final int STS_MARGIN_SECONDS = 5;

  private final StsClientProvider stsClientProvider;
  private final Function<AwsStorageConfigurationInfo, Optional<AwsCredentialsProvider>>
      credentialsResolver;

  private static final Logger LOGGER =
      LoggerFactory.getLogger(AwsCredentialsStorageIntegration.class);

  /** Test constructor — no cache, no request-scoped suppliers. */
  public AwsCredentialsStorageIntegration(
      StsClient fixedClient, AwsStorageConfigurationInfo storageConfig, RealmConfig realmConfig) {
    this(destination -> fixedClient, config -> Optional.empty(), storageConfig, realmConfig);
  }

  /** Test constructor with credentials. */
  public AwsCredentialsStorageIntegration(
      StsClientProvider stsClientProvider,
      Optional<AwsCredentialsProvider> credentialsProvider,
      AwsStorageConfigurationInfo storageConfig,
      RealmConfig realmConfig) {
    this(stsClientProvider, config -> credentialsProvider, storageConfig, realmConfig);
  }

  /** Constructor with credentials resolver (no cache). */
  public AwsCredentialsStorageIntegration(
      StsClientProvider stsClientProvider,
      Function<AwsStorageConfigurationInfo, Optional<AwsCredentialsProvider>> credentialsResolver,
      AwsStorageConfigurationInfo storageConfig,
      RealmConfig realmConfig) {
    this(stsClientProvider, credentialsResolver, null, storageConfig, realmConfig);
  }

  /** Production constructor with cache and realm config. */
  public AwsCredentialsStorageIntegration(
      StsClientProvider stsClientProvider,
      Function<AwsStorageConfigurationInfo, Optional<AwsCredentialsProvider>> credentialsResolver,
      org.apache.polaris.core.storage.cache.StorageCredentialCache cache,
      AwsStorageConfigurationInfo storageConfig,
      RealmConfig realmConfig) {
    super(cache, realmConfig, storageConfig);
    this.stsClientProvider = stsClientProvider;
    this.credentialsResolver = credentialsResolver;
  }

  @Override
  protected AwsStorageCredentialCacheKey buildCacheKey(
      @NonNull List<LocationGrant> grants, @NonNull CredentialVendingContext context) {
    RealmConfig realmConfig = realmConfig();
    String principalName = context.principalName().orElse("");
    String roleSessionName = resolveRoleSessionName(realmConfig, context, principalName);
    List<Tag> sessionTags = resolveSessionTags(realmConfig, context, principalName);
    return AwsStorageCredentialCacheKey.of(
        context.realm().orElse(""),
        storageConfig(),
        readLocations(grants),
        listLocations(grants),
        writeLocations(grants),
        roleSessionName,
        sessionTags,
        stsClientProvider,
        credentialsResolver,
        realmConfig);
  }

  /** Vends S3 STS credentials for one staged location with a fixed expiration bound. */
  public StorageAccessConfig getStagedStorageAccessConfig(
      LocationGrant grant,
      CredentialVendingContext context,
      StagedCredentialRequest request,
      Instant requestedAt,
      Clock clock) {
    var delegate = buildCacheKey(List.of(grant), context);
    var key =
        ImmutableStagedCacheKey.of(
            delegate, request, Duration.between(requestedAt, request.deadline()), clock);
    StorageAccessConfig config = getOrLoad(key);
    return request.hasUsableGrant(config, clock.instant()) ? config : key.load();
  }

  public record StagedCredentialRequest(UUID attemptId, List<String> actor, Instant deadline) {
    // The token deadline rounds down to a whole second.
    public static final int MIN_TOKEN_LIFETIME_SECONDS =
        MIN_STS_SESSION_SECONDS + STS_MARGIN_SECONDS + 1;

    public StagedCredentialRequest {
      actor = List.copyOf(actor);
    }

    private boolean hasUsableGrant(StorageAccessConfig access, Instant now) {
      return !access.credentials().isEmpty()
          && access
              .expiresAt()
              .filter(expiration -> expiration.isAfter(now) && !expiration.isAfter(deadline))
              .isPresent();
    }
  }

  @PolarisImmutable
  interface StagedCacheKey extends StorageCredentialCacheKey {
    @Value.Parameter(order = 1)
    AwsStorageCredentialCacheKey delegate();

    @Value.Parameter(order = 2)
    StagedCredentialRequest request();

    @Value.Parameter(order = 3)
    @Value.Auxiliary
    Duration remaining();

    @Value.Parameter(order = 4)
    @Value.Auxiliary
    Clock clock();

    @Override
    default RealmConfig realmConfig() {
      return delegate().realmConfig();
    }

    @Override
    default StorageAccessConfig load() {
      StorageAccessConfig access = compute(delegate(), Optional.of(remaining()));
      if (!request().hasUsableGrant(access, clock().instant())) {
        throw new ServiceFailureException(
            "STS did not issue credentials within the staged deadline");
      }
      return access;
    }
  }

  @Override
  protected StorageAccessConfig addExtraProperties(
      @NonNull StorageAccessConfig accessConfig, @NonNull Optional<String> refreshEndpoint) {
    return refreshEndpoint
        .map(endpoint ->
            withExtraProperty(
                accessConfig, StorageAccessProperty.AWS_REFRESH_CREDENTIALS_ENDPOINT, endpoint))
        .orElse(accessConfig);
  }

  private static Set<String> readLocations(List<LocationGrant> grants) {
    return locationsFor(grants, PolarisStorageActions.READ, PolarisStorageActions.ALL);
  }

  private static Set<String> listLocations(List<LocationGrant> grants) {
    return locationsFor(grants, PolarisStorageActions.LIST, PolarisStorageActions.ALL);
  }

  private static Set<String> writeLocations(List<LocationGrant> grants) {
    return locationsFor(
        grants,
        PolarisStorageActions.WRITE,
        PolarisStorageActions.DELETE,
        PolarisStorageActions.ALL);
  }

  private static Set<String> locationsFor(
      List<LocationGrant> grants, PolarisStorageActions... wantedActions) {
    EnumSet<PolarisStorageActions> wanted = EnumSet.noneOf(PolarisStorageActions.class);
    Collections.addAll(wanted, wantedActions);
    return grants.stream()
        .filter(g -> g.actions().stream().anyMatch(wanted::contains))
        .flatMap(g -> g.locations().stream())
        .collect(Collectors.toSet());
  }

  private static String resolveRoleSessionName(
      RealmConfig realmConfig, CredentialVendingContext context, String principalName) {
    List<String> sessionNameFieldNames =
        realmConfig.getConfig(FeatureConfiguration.SESSION_NAME_FIELDS_IN_SUBSCOPED_CREDENTIAL);
    String sessionNamePrefix = AwsSessionNameBuilder.extractPrefix(sessionNameFieldNames);
    List<SessionNameField> enabledSessionNameFields =
        sessionNameFieldNames.stream()
            .filter(t -> !t.startsWith(AwsSessionNameBuilder.PREFIX_CONFIG_TOKEN))
            .map(SessionNameField::fromConfigName)
            .flatMap(Optional::stream)
            .collect(Collectors.toList());
    if (!enabledSessionNameFields.isEmpty()) {
      return buildSessionName(principalName, context, enabledSessionNameFields, sessionNamePrefix);
    }
    if (realmConfig.getConfig(
        FeatureConfiguration.INCLUDE_PRINCIPAL_NAME_IN_SUBSCOPED_CREDENTIAL)) {
      return AwsRoleSessionNameSanitizer.sanitize("polaris-" + principalName);
    }
    return AwsSessionNameBuilder.DEFAULT_SESSION_NAME;
  }

  private static List<Tag> resolveSessionTags(
      RealmConfig realmConfig, CredentialVendingContext context, String principalName) {
    List<String> sessionTagFieldNames =
        realmConfig.getConfig(FeatureConfiguration.SESSION_TAGS_IN_SUBSCOPED_CREDENTIAL);
    if (sessionTagFieldNames.isEmpty() || context.equals(CredentialVendingContext.empty())) {
      return List.of();
    }
    Set<SessionTagField> enabledSessionTagFields =
        sessionTagFieldNames.stream()
            .map(SessionTagField::fromConfigName)
            .flatMap(Optional::stream)
            .collect(Collectors.toCollection(() -> EnumSet.noneOf(SessionTagField.class)));
    return buildSessionTags(principalName, context, enabledSessionTagFields);
  }

  /** Mint a fresh {@link StorageAccessConfig} for the given AWS cache key. */
  static StorageAccessConfig compute(AwsStorageCredentialCacheKey key) {
    return compute(key, Optional.empty());
  }

  private static StorageAccessConfig compute(
      AwsStorageCredentialCacheKey key, Optional<Duration> stagedLifetime) {
    RealmConfig realmConfig = key.realmConfig();
    AwsStorageConfigurationInfo awsStorageConfig = key.storageConfig();
    int storageCredentialDurationSeconds =
        realmConfig.getConfig(STORAGE_CREDENTIAL_DURATION_SECONDS);
    if (stagedLifetime.isPresent()) {
      long remaining = stagedLifetime.get().toSeconds() - STS_MARGIN_SECONDS;
      if (!shouldUseSts(awsStorageConfig)
          || storageCredentialDurationSeconds < MIN_STS_SESSION_SECONDS) {
        throw new UnsupportedOperationException(
            "Staged S3 credential vending requires STS and a session duration of at least "
                + MIN_STS_SESSION_SECONDS
                + " seconds");
      }
      if (remaining < MIN_STS_SESSION_SECONDS) {
        throw new StagedCredentialDeadlineException(
            "STS cannot issue a staged session within the remaining lifetime");
      }
      storageCredentialDurationSeconds =
          (int) Math.min(storageCredentialDurationSeconds, remaining);
    }
    String region = awsStorageConfig.getRegion();
    StorageAccessConfig.Builder accessConfig = StorageAccessConfig.builder();
    String roleSessionName = key.roleSessionName();

    if (shouldUseSts(awsStorageConfig)) {
      AssumeRoleRequest.Builder request =
          AssumeRoleRequest.builder()
              .externalId(awsStorageConfig.getExternalId())
              .roleArn(awsStorageConfig.getRoleARN())
              .roleSessionName(roleSessionName)
              .policy(
                  policyString(
                          awsStorageConfig,
                          key.allowedReadLocations(),
                          key.allowedListLocations(),
                          key.allowedWriteLocations(),
                          region)
                      .toJson())
              .durationSeconds(storageCredentialDurationSeconds);

      List<Tag> sessionTags = key.sessionTags();
      if (!sessionTags.isEmpty()) {
        request.tags(sessionTags);
        // Mark all tags as transitive for role chaining support
        request.transitiveTagKeys(sessionTags.stream().map(Tag::key).collect(Collectors.toList()));
      }

      key.credentialsResolver()
          .apply(awsStorageConfig)
          .ifPresent(cp -> request.overrideConfiguration(b -> b.credentialsProvider(cp)));

      @SuppressWarnings("resource")
      // Note: stsClientProvider returns "thin" clients that do not need closing
      StsClient stsClient =
          key.stsClientProvider()
              .stsClient(StsDestination.of(awsStorageConfig.getStsEndpointUri(), region));

      AssumeRoleResponse response;
      try {
        response = stsClient.assumeRole(request.build());
      } catch (SdkException e) {
        if (stagedLifetime.isEmpty() || !isTransientStsFailure(e)) {
          throw e;
        }
        throw new ServiceUnavailableException("STS is temporarily unavailable for staged vending");
      }
      var credentials = response.credentials();
      if (stagedLifetime.isPresent() && credentials == null) {
        throw new ServiceFailureException("STS did not issue staged credentials");
      }
      Instant expiration = credentials.expiration();
      accessConfig.put(StorageAccessProperty.AWS_KEY_ID, credentials.accessKeyId());
      accessConfig.put(StorageAccessProperty.AWS_SECRET_KEY, credentials.secretAccessKey());
      accessConfig.put(StorageAccessProperty.AWS_TOKEN, credentials.sessionToken());
      if (expiration != null) {
        accessConfig.put(
            StorageAccessProperty.AWS_SESSION_TOKEN_EXPIRES_AT_MS,
            String.valueOf(expiration.toEpochMilli()));
        if (stagedLifetime.isPresent()) {
          // Retain provider precision for the deadline check. The client property uses millis.
          accessConfig.expiresAt(expiration);
        }
      }
    }

    if (region != null) {
      accessConfig.put(StorageAccessProperty.CLIENT_REGION, region);
    }

    URI endpointUri = awsStorageConfig.getEndpointUri();
    if (endpointUri != null) {
      accessConfig.put(StorageAccessProperty.AWS_ENDPOINT, endpointUri.toString());
    }
    URI internalEndpointUri = awsStorageConfig.getInternalEndpointUri();
    if (internalEndpointUri != null) {
      accessConfig.putInternalProperty(
          StorageAccessProperty.AWS_ENDPOINT.getPropertyName(), internalEndpointUri.toString());
    }

    if (Boolean.TRUE.equals(awsStorageConfig.getPathStyleAccess())) {
      accessConfig.put(StorageAccessProperty.AWS_PATH_STYLE_ACCESS, Boolean.TRUE.toString());
    }

    if ("aws-us-gov".equals(awsStorageConfig.getAwsPartition()) && region == null) {
      throw new IllegalArgumentException(
          String.format(
              "AWS region must be set when using partition %s",
              awsStorageConfig.getAwsPartition()));
    }

    return accessConfig.build();
  }

  private static boolean isTransientStsFailure(SdkException exception) {
    return exception.retryable()
        || (exception instanceof SdkServiceException serviceException
            && (serviceException.isThrottlingException()
                || serviceException.isRetryableException()
                || serviceException.statusCode() == 408
                || serviceException.statusCode() >= 500));
  }

  private static boolean shouldUseSts(AwsStorageConfigurationInfo storageConfig) {
    return !Boolean.TRUE.equals(storageConfig.getStsUnavailable());
  }

  private static boolean shouldUseKms(AwsStorageConfigurationInfo storageConfig) {
    return !Boolean.TRUE.equals(storageConfig.getKmsUnavailable());
  }

  /**
   * Generate an IamPolicy honoring per-action grants: {@code readLocations} get GetObject /
   * GetObjectVersion, {@code listLocations} get ListBucket with prefix conditions, {@code
   * writeLocations} get PutObject / DeleteObject / AbortMultipartUpload. Buckets that appear in any
   * set get GetBucketLocation. If the resulting policy would have no statements (e.g. all three
   * location sets are empty and no KMS configuration applies), a single explicit {@code Deny *}
   * statement is emitted so we don't send an empty policy to AWS and inadvertently assume the role
   * with full privileges.
   */
  private static IamPolicy policyString(
      AwsStorageConfigurationInfo storageConfigurationInfo,
      Set<String> readLocations,
      Set<String> listLocations,
      Set<String> writeLocations,
      String region) {
    IamPolicy.Builder policyBuilder = IamPolicy.builder();
    IamStatement.Builder allowGetObjectStatementBuilder =
        IamStatement.builder()
            .effect(IamEffect.ALLOW)
            .addAction("s3:GetObject")
            .addAction("s3:GetObjectVersion");
    Map<String, IamStatement.Builder> bucketListStatementBuilder = new HashMap<>();
    Map<String, IamStatement.Builder> bucketGetLocationStatementBuilder = new HashMap<>();

    String arnPrefix = s3ArnPrefix(storageConfigurationInfo);
    List<String> encryptionKeys = storageConfigurationInfo.getEffectiveEncryptionKeys();
    List<String> decryptionKeys = storageConfigurationInfo.getDecryptionKeys();

    readLocations.forEach(location -> {
      StorageUri uri = StorageUri.parse(location);
      String escapedObjectPrefix = escapeIamGlobLiteral(parseS3Path(uri));
      allowGetObjectStatementBuilder.addResource(
          IamResource.create(
              arnPrefix + StorageUtil.concatFilePrefixes(escapedObjectPrefix, "*", "/")));
    });

    listLocations.forEach(location -> {
      StorageUri uri = StorageUri.parse(location);
      final var bucket = arnPrefix + uri.authority();
      String escapedListPrefix = escapeIamGlobLiteral(trimLeadingSlash(uri.rawPath()));
      bucketListStatementBuilder
          .computeIfAbsent(
              bucket,
              (String key) ->
                  IamStatement.builder()
                      .effect(IamEffect.ALLOW)
                      .addAction("s3:ListBucket")
                      .addResource(key))
          .addCondition(
              IamConditionOperator.STRING_LIKE,
              "s3:prefix",
              escapedListPrefix.isEmpty()
                  ? "*"
                  : StorageUtil.concatFilePrefixes(escapedListPrefix, "*", "/"));
    });

    Stream.of(readLocations, listLocations, writeLocations)
        .flatMap(Set::stream)
        .distinct()
        .forEach(location -> {
          final var bucket = arnPrefix + StorageUri.parse(location).authority();
          bucketGetLocationStatementBuilder.computeIfAbsent(
              bucket,
              key ->
                  IamStatement.builder()
                      .effect(IamEffect.ALLOW)
                      .addAction("s3:GetBucketLocation")
                      .addResource(key));
        });

    int statementCount = 0;
    boolean canWrite = !writeLocations.isEmpty();
    if (canWrite) {
      IamStatement.Builder allowPutObjectStatementBuilder =
          IamStatement.builder()
              .effect(IamEffect.ALLOW)
              .addAction("s3:PutObject")
              .addAction("s3:DeleteObject")
              .addAction("s3:AbortMultipartUpload");
      writeLocations.forEach(location -> {
        StorageUri uri = StorageUri.parse(location);
        String escapedObjectPrefix = escapeIamGlobLiteral(parseS3Path(uri));
        allowPutObjectStatementBuilder.addResource(
            IamResource.create(
                arnPrefix + StorageUtil.concatFilePrefixes(escapedObjectPrefix, "*", "/")));
      });
      policyBuilder.addStatement(allowPutObjectStatementBuilder.build());
      statementCount++;
    }
    if (shouldUseKms(storageConfigurationInfo)) {
      if (addKmsKeyPolicy(
          encryptionKeys,
          decryptionKeys,
          policyBuilder,
          canWrite,
          region,
          storageConfigurationInfo.getAwsAccountId(),
          storageConfigurationInfo.getAwsPartition())) {
        statementCount++;
      }
    }
    for (IamStatement.Builder statementBuilder : bucketListStatementBuilder.values()) {
      policyBuilder.addStatement(statementBuilder.build());
      statementCount++;
    }
    for (IamStatement.Builder statementBuilder : bucketGetLocationStatementBuilder.values()) {
      policyBuilder.addStatement(statementBuilder.build());
      statementCount++;
    }

    // Only emit the GetObject statement when there are read locations to bind it to; an
    // ALLOW statement with no Resource is rejected as a malformed policy by STS.
    if (!readLocations.isEmpty()) {
      policyBuilder.addStatement(allowGetObjectStatementBuilder.build());
      statementCount++;
    }
    if (statementCount == 0) {
      // Avoid sending an empty policy to STS, which would cause the assumed role to fall back
      // to its full privileges. An explicit deny-everything yields a well-formed but useless
      // credential.
      policyBuilder.addStatement(
          IamStatement.builder().effect(IamEffect.DENY).addAction("*").addResource("*").build());
    }
    return policyBuilder.build();
  }

  private static boolean addKmsKeyPolicy(
      List<String> encryptionKeys,
      List<String> decryptionKeys,
      IamPolicy.Builder policyBuilder,
      boolean canWrite,
      String region,
      String accountId,
      String awsPartition) {

    boolean hasEncryptionKeys = hasKmsKeys(encryptionKeys);
    boolean hasDecryptionKeys = hasKmsKeys(decryptionKeys);
    boolean isAwsS3 = region != null && accountId != null;

    // Nothing to do if no keys are configured and not AWS S3
    if (!hasEncryptionKeys && !hasDecryptionKeys && !isAwsS3) {
      return false;
    }

    boolean statementAdded = false;
    if (hasEncryptionKeys && canWrite) {
      IamStatement.Builder allowEncryption = buildKmsEncryptionStatement();
      addKmsKeyResources(encryptionKeys, allowEncryption, "encryption");
      policyBuilder.addStatement(allowEncryption.build());
      statementAdded = true;
    }

    LinkedHashSet<String> remainingDecryptionKeys = new LinkedHashSet<>();
    if (hasDecryptionKeys) {
      remainingDecryptionKeys.addAll(decryptionKeys);
    }
    if (hasEncryptionKeys) {
      if (canWrite) {
        remainingDecryptionKeys.removeAll(encryptionKeys);
      } else {
        remainingDecryptionKeys.addAll(encryptionKeys);
      }
    }
    if (!remainingDecryptionKeys.isEmpty()) {
      IamStatement.Builder allowDecryption = buildKmsDecryptionStatement();
      addKmsKeyResources(List.copyOf(remainingDecryptionKeys), allowDecryption, "decryption");
      policyBuilder.addStatement(allowDecryption.build());
      statementAdded = true;
    }

    // Only add wildcard KMS access for read-only operations on AWS S3 when no specific keys are
    // configured. This does not apply to services like Minio where region and accountId are not
    // available.
    boolean shouldAddWildcard = !hasEncryptionKeys && !hasDecryptionKeys && !canWrite && isAwsS3;
    if (shouldAddWildcard) {
      IamStatement.Builder allowKms = buildKmsDecryptionStatement();
      addAllKeysResource(awsPartition, region, accountId, allowKms);
      policyBuilder.addStatement(allowKms.build());
      statementAdded = true;
    }
    return statementAdded;
  }

  private static IamStatement.Builder buildKmsEncryptionStatement() {
    return IamStatement.builder()
        .effect(IamEffect.ALLOW)
        .addAction("kms:DescribeKey")
        .addAction("kms:Decrypt")
        .addAction("kms:Encrypt")
        .addAction("kms:GenerateDataKey")
        .addAction("kms:GenerateDataKeyWithoutPlaintext");
  }

  private static IamStatement.Builder buildKmsDecryptionStatement() {
    return IamStatement.builder()
        .effect(IamEffect.ALLOW)
        .addAction("kms:DescribeKey")
        .addAction("kms:Decrypt");
  }

  private static void addKmsKeyResource(
      String kmsKeyArn, IamStatement.Builder allowKms, String keyType) {
    if (kmsKeyArn != null) {
      LOGGER.debug("Adding {} KMS key policy for key {}", keyType, kmsKeyArn);
      allowKms.addResource(IamResource.create(kmsKeyArn));
    }
  }

  private static boolean hasKmsKeys(List<String> kmsKeys) {
    return kmsKeys != null && !kmsKeys.isEmpty();
  }

  private static void addKmsKeyResources(
      List<String> kmsKeys, IamStatement.Builder allowKms, String keyType) {
    kmsKeys.forEach(keyArn -> addKmsKeyResource(keyArn, allowKms, keyType));
  }

  private static void addAllKeysResource(
      String awsPartition, String region, String accountId, IamStatement.Builder allowKms) {
    String allKeysArn = arnKeyAll(awsPartition, region, accountId);
    allowKms.addResource(IamResource.create(allKeysArn));
    LOGGER.debug("Adding KMS key policy for all keys in account {}", accountId);
  }

  private static String arnKeyAll(String awsPartition, String region, String accountId) {
    return String.format(
        "arn:%s:kms:%s:%s:key/*", awsPartition != null ? awsPartition : "aws", region, accountId);
  }

  private static String s3ArnPrefix(AwsStorageConfigurationInfo storageConfig) {
    String roleArn = storageConfig.getRoleARN();
    // Dell ECS uses role URNs, but requires the AWS partition in S3 policy resource ARNs.
    if (roleArn != null && roleArn.startsWith("urn:ecs:")) {
      return "arn:aws:s3:::";
    }
    String awsPartition = storageConfig.getAwsPartition();
    return String.format("arn:%s:s3:::", awsPartition != null ? awsPartition : "aws");
  }

  private static @NonNull String parseS3Path(StorageUri uri) {
    String bucket = uri.authority();
    String path = trimLeadingSlash(uri.rawPath());
    return String.join("/", bucket, path);
  }

  /**
   * Escapes IAM pattern characters that must remain literal inside object resource ARNs and {@link
   * IamConditionOperator#STRING_LIKE StringLike} conditions.
   */
  @VisibleForTesting
  static @NonNull String escapeIamGlobLiteral(String value) {
    StringBuilder escaped = new StringBuilder(value.length() + 8);
    for (int i = 0; i < value.length(); i++) {
      char c = value.charAt(i);
      switch (c) {
        case '*' -> escaped.append("${*}");
        case '?' -> escaped.append("${?}");
        case '$' -> escaped.append("${$}");
        default -> escaped.append(c);
      }
    }
    return escaped.toString();
  }
}
