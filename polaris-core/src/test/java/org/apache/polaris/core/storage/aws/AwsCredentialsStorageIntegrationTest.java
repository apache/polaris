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

import static org.apache.polaris.core.config.FeatureConfiguration.INCLUDE_PRINCIPAL_NAME_IN_SUBSCOPED_CREDENTIAL;
import static org.apache.polaris.core.config.FeatureConfiguration.SESSION_NAME_FIELDS_IN_SUBSCOPED_CREDENTIAL;
import static org.apache.polaris.core.config.FeatureConfiguration.SESSION_TAGS_IN_SUBSCOPED_CREDENTIAL;
import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.apache.polaris.core.auth.PolarisPrincipal;
import org.apache.polaris.core.collection.AttributeMap;
import org.apache.polaris.core.config.FeatureConfiguration;
import org.apache.polaris.core.config.RealmConfig;
import org.apache.polaris.core.config.RealmConfigImpl;
import org.apache.polaris.core.storage.BaseStorageIntegrationTest;
import org.apache.polaris.core.storage.CredentialVendingContext;
import org.apache.polaris.core.storage.LocationGrant;
import org.apache.polaris.core.storage.PolarisStorageActions;
import org.apache.polaris.core.storage.StorageAccessConfig;
import org.apache.polaris.core.storage.StorageAccessProperty;
import org.apache.polaris.core.storage.cache.StorageCredentialCache;
import org.assertj.core.api.Assertions;
import org.assertj.core.api.InstanceOfAssertFactories;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.policybuilder.iam.IamAction;
import software.amazon.awssdk.policybuilder.iam.IamCondition;
import software.amazon.awssdk.policybuilder.iam.IamConditionOperator;
import software.amazon.awssdk.policybuilder.iam.IamEffect;
import software.amazon.awssdk.policybuilder.iam.IamPolicy;
import software.amazon.awssdk.policybuilder.iam.IamResource;
import software.amazon.awssdk.policybuilder.iam.IamStatement;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest;
import software.amazon.awssdk.services.sts.model.AssumeRoleResponse;
import software.amazon.awssdk.services.sts.model.Credentials;
import software.amazon.awssdk.services.sts.model.StsException;
import software.amazon.awssdk.services.sts.model.Tag;

class AwsCredentialsStorageIntegrationTest extends BaseStorageIntegrationTest {

  private static List<LocationGrant> toGrants(
      Set<String> readLocations, Set<String> listLocations, Set<String> writeLocations) {
    List<LocationGrant> grants = new ArrayList<>();
    if (!readLocations.isEmpty()) {
      grants.add(new LocationGrant(readLocations, Set.of(PolarisStorageActions.READ)));
    }
    if (!listLocations.isEmpty()) {
      grants.add(new LocationGrant(listLocations, Set.of(PolarisStorageActions.LIST)));
    }
    if (!writeLocations.isEmpty()) {
      grants.add(new LocationGrant(writeLocations, Set.of(PolarisStorageActions.WRITE)));
    }
    return grants;
  }

  public static final Instant EXPIRE_TIME = Instant.now().plusMillis(3600_000);

  public static final RealmConfig PRINCIPAL_INCLUDER_REALM_CONFIG =
      enabledFeatures(INCLUDE_PRINCIPAL_NAME_IN_SUBSCOPED_CREDENTIAL);

  // Session tags enabled with the default fields: catalog, namespace, table, principal, roles
  private static final RealmConfig SESSION_TAGS_ENABLED_CONFIG =
      sessionTagFields("catalog", "namespace", "table", "principal", "roles");

  // Session tags enabled with realm + default fields
  private static final RealmConfig SESSION_TAGS_WITH_REALM_CONFIG =
      sessionTagFields("realm", "catalog", "namespace", "table", "principal", "roles");

  // Session tags enabled with all fields including trace_id
  private static final RealmConfig SESSION_TAGS_WITH_TRACE_ID_CONFIG =
      sessionTagFields("catalog", "namespace", "table", "principal", "roles", "trace_id");

  public static final AssumeRoleResponse ASSUME_ROLE_RESPONSE =
      AssumeRoleResponse.builder()
          .credentials(
              Credentials.builder()
                  .accessKeyId("accessKey")
                  .secretAccessKey("secretKey")
                  .sessionToken("sess")
                  .expiration(EXPIRE_TIME)
                  .build())
          .build();
  public static final String AWS_PARTITION = "aws";
  public static final PolarisPrincipal POLARIS_PRINCIPAL =
      PolarisPrincipal.of("test-principal", AttributeMap.EMPTY, Set.of());
  private static final CredentialVendingContext CONTEXT_WITH_PRINCIPAL =
      CredentialVendingContext.builder()
          .principalName(Optional.of(POLARIS_PRINCIPAL.getName()))
          .build();

  @SafeVarargs
  private static RealmConfig enabledFeatures(FeatureConfiguration<Boolean>... enabledOptions) {
    return new RealmConfigImpl(
        (rc, name) ->
            Arrays.stream(enabledOptions).anyMatch(o -> o.key().equals(name)) ? "true" : null,
        () -> "realm");
  }

  private static RealmConfig sessionTagFields(String... fields) {
    return new RealmConfigImpl(
        (rc, name) -> {
          if (name.equals(SESSION_TAGS_IN_SUBSCOPED_CREDENTIAL.key())) {
            return List.of(fields);
          }
          return null;
        },
        () -> "realm");
  }

  @ParameterizedTest
  @ValueSource(strings = {"s3a", "s3"})
  public void testGetSubscopedCreds(String scheme) {
    StsClient stsClient = Mockito.mock(StsClient.class);
    String roleARN = "arn:aws:iam::012345678901:role/jdoe";
    String externalId = "externalId";

    Mockito.when(stsClient.assumeRole(Mockito.isA(AssumeRoleRequest.class)))
        .thenAnswer(invocation -> {
          assertThat(invocation.getArguments()[0])
              .isInstanceOf(AssumeRoleRequest.class)
              .asInstanceOf(InstanceOfAssertFactories.type(AssumeRoleRequest.class))
              .returns(externalId, AssumeRoleRequest::externalId)
              .returns(roleARN, AssumeRoleRequest::roleArn)
              .returns(
                  "PolarisAwsCredentialsStorageIntegration", AssumeRoleRequest::roleSessionName)
              // ensure that the policy content does not refer to S3A
              .extracting(AssumeRoleRequest::policy)
              .doesNotMatch(s -> s.contains("s3a"));
          return ASSUME_ROLE_RESPONSE;
        });
    String warehouseDir = scheme + "://bucket/path/to/warehouse";
    AwsStorageConfigurationInfo config =
        AwsStorageConfigurationInfo.builder()
            .addAllowedLocation(warehouseDir)
            .roleARN(roleARN)
            .externalId(externalId)
            .build();
    StorageAccessConfig storageAccessConfig =
        new AwsCredentialsStorageIntegration(stsClient, config, EMPTY_REALM_CONFIG)
            .getStorageAccessConfig(
                toGrants(
                    Set.of(warehouseDir + "/namespace/table"),
                    Set.of(warehouseDir + "/namespace/table"),
                    Set.of(warehouseDir + "/namespace/table")),
                Optional.of("/namespace/table/credentials"),
                CredentialVendingContext.empty());
    assertThat(storageAccessConfig.credentials())
        .isNotEmpty()
        .containsEntry(StorageAccessProperty.AWS_TOKEN.getPropertyName(), "sess")
        .containsEntry(StorageAccessProperty.AWS_KEY_ID.getPropertyName(), "accessKey")
        .containsEntry(StorageAccessProperty.AWS_SECRET_KEY.getPropertyName(), "secretKey")
        .containsEntry(
            StorageAccessProperty.AWS_SESSION_TOKEN_EXPIRES_AT_MS.getPropertyName(),
            String.valueOf(EXPIRE_TIME.toEpochMilli()));
    assertThat(storageAccessConfig.extraProperties())
        .containsEntry(
            StorageAccessProperty.AWS_REFRESH_CREDENTIALS_ENDPOINT.getPropertyName(),
            "/namespace/table/credentials");
  }

  // uses different realm config with INCLUDE_PRINCIPAL_NAME_IN_SUBSCOPED_CREDENTIAL set to true
  // tests that the resulting role session name includes principal name
  @Test
  public void testGetSubscopedCredsRoleSessionNameWithPrincipalIncluded() {
    StsClient stsClient = Mockito.mock(StsClient.class);
    String roleARN = "arn:aws:iam::012345678901:role/jdoe";
    String externalId = "externalId";

    Mockito.when(stsClient.assumeRole(Mockito.isA(AssumeRoleRequest.class)))
        .thenAnswer(invocation -> {
          assertThat(invocation.getArguments()[0])
              .isInstanceOf(AssumeRoleRequest.class)
              .asInstanceOf(InstanceOfAssertFactories.type(AssumeRoleRequest.class))
              .returns(externalId, AssumeRoleRequest::externalId)
              .returns(roleARN, AssumeRoleRequest::roleArn)
              .returns("polaris-test-principal", AssumeRoleRequest::roleSessionName);
          return ASSUME_ROLE_RESPONSE;
        });
    String warehouseDir = "s3://bucket/path/to/warehouse";
    AwsStorageConfigurationInfo config =
        AwsStorageConfigurationInfo.builder()
            .addAllowedLocation(warehouseDir)
            .roleARN(roleARN)
            .externalId(externalId)
            .build();
    StorageAccessConfig storageAccessConfig =
        new AwsCredentialsStorageIntegration(stsClient, config, PRINCIPAL_INCLUDER_REALM_CONFIG)
            .getStorageAccessConfig(
                toGrants(
                    Set.of(warehouseDir + "/namespace/table"),
                    Set.of(warehouseDir + "/namespace/table"),
                    Set.of(warehouseDir + "/namespace/table")),
                Optional.of("/namespace/table/credentials"),
                CONTEXT_WITH_PRINCIPAL);
  }

  @ParameterizedTest
  @ValueSource(strings = {AWS_PARTITION, "aws-cn", "aws-us-gov"})
  public void testGetSubscopedCredsInlinePolicy(String awsPartition) {
    String roleARN;
    String region;
    switch (awsPartition) {
      case AWS_PARTITION:
        roleARN = "arn:aws:iam::012345678901:role/jdoe";
        region = "us-east-1";
        break;
      case "aws-cn":
        roleARN = "arn:aws-cn:iam::012345678901:role/jdoe";
        region = "Beijing";
        break;
      case "aws-us-gov":
        roleARN = "arn:aws-us-gov:iam::012345678901:role/jdoe";
        region = "us-gov-west-1";
        break;
      default:
        throw new IllegalArgumentException("Unknown aws partition: " + awsPartition);
    }
    StsClient stsClient = Mockito.mock(StsClient.class);
    String externalId = "externalId";
    String bucket = "bucket";
    String warehouseKeyPrefix = "path/to/warehouse";
    String firstPath = warehouseKeyPrefix + "/namespace/table";
    String secondPath = warehouseKeyPrefix + "/oldnamespace/table";
    Mockito.when(stsClient.assumeRole(Mockito.isA(AssumeRoleRequest.class)))
        .thenAnswer(invocation -> {
          assertThat(invocation.getArguments()[0])
              .isInstanceOf(AssumeRoleRequest.class)
              .asInstanceOf(InstanceOfAssertFactories.type(AssumeRoleRequest.class))
              .extracting(AssumeRoleRequest::policy)
              .extracting(IamPolicy::fromJson)
              .satisfies(policy -> {
                assertThat(policy)
                    .extracting(IamPolicy::statements)
                    .asInstanceOf(InstanceOfAssertFactories.list(IamStatement.class))
                    .hasSize(4)
                    .satisfiesExactly(
                        statement ->
                            assertThat(statement)
                                .returns(IamEffect.ALLOW, IamStatement::effect)
                                .returns(
                                    List.of(
                                        IamResource.create(s3Arn(awsPartition, bucket, firstPath))),
                                    IamStatement::resources)
                                .returns(
                                    List.of(
                                        IamAction.create("s3:PutObject"),
                                        IamAction.create("s3:DeleteObject"),
                                        IamAction.create("s3:AbortMultipartUpload")),
                                    IamStatement::actions),
                        statement ->
                            assertThat(statement)
                                .returns(IamEffect.ALLOW, IamStatement::effect)
                                .returns(
                                    List.of(IamResource.create(s3Arn(awsPartition, bucket, null))),
                                    IamStatement::resources)
                                .returns(
                                    List.of(IamAction.create("s3:ListBucket")),
                                    IamStatement::actions)
                                .returns(
                                    List.of(IamResource.create(s3Arn(awsPartition, bucket, null))),
                                    IamStatement::resources)
                                .satisfies(st ->
                                    assertThat(st.conditions())
                                        .containsExactlyInAnyOrder(
                                            IamCondition.builder()
                                                .operator(IamConditionOperator.STRING_LIKE)
                                                .key("s3:prefix")
                                                .value(secondPath + "/*")
                                                .build(),
                                            IamCondition.builder()
                                                .operator(IamConditionOperator.STRING_LIKE)
                                                .key("s3:prefix")
                                                .value(firstPath + "/*")
                                                .build())),
                        statement ->
                            assertThat(statement)
                                .returns(IamEffect.ALLOW, IamStatement::effect)
                                .satisfies(st ->
                                    assertThat(st.resources())
                                        .contains(
                                            IamResource.create(s3Arn(awsPartition, bucket, null))))
                                .returns(
                                    List.of(IamAction.create("s3:GetBucketLocation")),
                                    IamStatement::actions),
                        statement ->
                            assertThat(statement)
                                .returns(IamEffect.ALLOW, IamStatement::effect)
                                .satisfies(st ->
                                    assertThat(st.resources())
                                        .containsExactlyInAnyOrder(
                                            IamResource.create(
                                                s3Arn(awsPartition, bucket, firstPath)),
                                            IamResource.create(
                                                s3Arn(awsPartition, bucket, secondPath))))
                                .returns(
                                    List.of(
                                        IamAction.create("s3:GetObject"),
                                        IamAction.create("s3:GetObjectVersion")),
                                    IamStatement::actions));
              });
          return ASSUME_ROLE_RESPONSE;
        });
    AwsStorageConfigurationInfo config =
        AwsStorageConfigurationInfo.builder()
            .addAllowedLocation(s3Path(bucket, warehouseKeyPrefix))
            .roleARN(roleARN)
            .externalId(externalId)
            .region(region)
            .build();
    switch (awsPartition) {
      case "aws-cn":
      case AWS_PARTITION:
      case "aws-us-gov":
        StorageAccessConfig storageAccessConfig =
            new AwsCredentialsStorageIntegration(stsClient, config, EMPTY_REALM_CONFIG)
                .getStorageAccessConfig(
                    toGrants(
                        Set.of(s3Path(bucket, firstPath), s3Path(bucket, secondPath)),
                        Set.of(s3Path(bucket, firstPath), s3Path(bucket, secondPath)),
                        Set.of(s3Path(bucket, firstPath))),
                    Optional.empty(),
                    CredentialVendingContext.empty());
        assertThat(storageAccessConfig.credentials())
            .isNotEmpty()
            .containsEntry(StorageAccessProperty.AWS_TOKEN.getPropertyName(), "sess")
            .containsEntry(StorageAccessProperty.AWS_KEY_ID.getPropertyName(), "accessKey")
            .containsEntry(StorageAccessProperty.AWS_SECRET_KEY.getPropertyName(), "secretKey")
            .containsEntry(
                StorageAccessProperty.AWS_SESSION_TOKEN_EXPIRES_AT_MS.getPropertyName(),
                String.valueOf(EXPIRE_TIME.toEpochMilli()));
        break;
      default:
        throw new IllegalArgumentException("Unknown aws partition: " + awsPartition);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"s3://bucket", "s3://bucket/"})
  public void testGetSubscopedCredsAllowsListingAtBucketRoot(String bucketRoot) {
    StsClient stsClient = Mockito.mock(StsClient.class);
    String roleARN = "arn:aws:iam::012345678901:role/jdoe";
    String externalId = "externalId";
    String bucket = "bucket";

    Mockito.when(stsClient.assumeRole(Mockito.isA(AssumeRoleRequest.class)))
        .thenAnswer(invocation -> {
          AssumeRoleRequest request = invocation.getArgument(0);
          IamPolicy policy = IamPolicy.fromJson(request.policy());

          assertThat(policy.statements())
              .anySatisfy(statement ->
                  assertThat(statement)
                      .returns(List.of(IamAction.create("s3:ListBucket")), IamStatement::actions)
                      .satisfies(st ->
                          assertThat(st.conditions())
                              .containsExactly(
                                  IamCondition.builder()
                                      .operator(IamConditionOperator.STRING_LIKE)
                                      .key("s3:prefix")
                                      .value("*")
                                      .build())));

          assertThat(policy.statements())
              .anySatisfy(statement ->
                  assertThat(statement)
                      .returns(
                          List.of(
                              IamAction.create("s3:GetObject"),
                              IamAction.create("s3:GetObjectVersion")),
                          IamStatement::actions)
                      .returns(
                          List.of(
                              IamResource.create(
                                  "arn:" + AWS_PARTITION + ":s3:::" + bucket + "/*")),
                          IamStatement::resources));

          return ASSUME_ROLE_RESPONSE;
        });

    new AwsCredentialsStorageIntegration(
            stsClient,
            AwsStorageConfigurationInfo.builder()
                .addAllowedLocation(bucketRoot)
                .roleARN(roleARN)
                .externalId(externalId)
                .region("us-east-1")
                .build(),
            EMPTY_REALM_CONFIG)
        .getStorageAccessConfig(
            toGrants(Set.of(bucketRoot), Set.of(bucketRoot), Set.of(bucketRoot)),
            Optional.empty(),
            CredentialVendingContext.empty());
  }

  @Test
  public void testGetSubscopedCredsEcsInlinePolicy() {
    StsClient stsClient = Mockito.mock(StsClient.class);
    String roleARN = "urn:ecs:iam::namespace:role/s3assumeRole";
    Mockito.when(stsClient.assumeRole(Mockito.isA(AssumeRoleRequest.class)))
        .thenAnswer(invocation -> {
          AssumeRoleRequest request = invocation.getArgument(0);
          assertThat(request.roleArn()).isEqualTo(roleARN);
          assertThat(IamPolicy.fromJson(request.policy()).statements())
              .hasSize(4)
              .flatExtracting(IamStatement::resources)
              .containsOnly(
                  IamResource.create("arn:aws:s3:::bucket"),
                  IamResource.create("arn:aws:s3:::bucket/path/to/warehouse/namespace/table/*"));
          return ASSUME_ROLE_RESPONSE;
        });
    String warehouseDir = "s3://bucket/path/to/warehouse";
    AwsStorageConfigurationInfo config =
        AwsStorageConfigurationInfo.builder()
            .addAllowedLocation(warehouseDir)
            .roleARN(roleARN)
            .build();
    new AwsCredentialsStorageIntegration(stsClient, config, EMPTY_REALM_CONFIG)
        .getStorageAccessConfig(
            toGrants(
                Set.of(warehouseDir + "/namespace/table"),
                Set.of(warehouseDir + "/namespace/table"),
                Set.of(warehouseDir + "/namespace/table")),
            Optional.empty(),
            CredentialVendingContext.empty());
  }

  @Test
  public void testGetSubscopedCredsInlinePolicyEscapesIamSpecialCharacters() {
    StsClient stsClient = Mockito.mock(StsClient.class);
    String roleARN = "arn:aws:iam::012345678901:role/jdoe";
    String externalId = "externalId";
    String bucket = "bucket";
    String warehouseKeyPrefix = "path/to/warehouse";
    String specialLocation = "s3://bucket/" + warehouseKeyPrefix + "/ns*?$/tb$?*";
    String escapedSpecialPath = "path/to/warehouse/ns${*}${?}${$}/tb${$}${?}${*}";

    Mockito.when(stsClient.assumeRole(Mockito.isA(AssumeRoleRequest.class)))
        .thenAnswer(invocation -> {
          AssumeRoleRequest request = invocation.getArgument(0);
          IamPolicy policy = IamPolicy.fromJson(request.policy());

          assertThat(policy.statements())
              .anySatisfy(statement ->
                  assertThat(statement)
                      .returns(
                          List.of(
                              IamAction.create("s3:PutObject"),
                              IamAction.create("s3:DeleteObject"),
                              IamAction.create("s3:AbortMultipartUpload")),
                          IamStatement::actions)
                      .returns(
                          List.of(
                              IamResource.create(s3Arn(AWS_PARTITION, bucket, escapedSpecialPath))),
                          IamStatement::resources));

          assertThat(policy.statements())
              .anySatisfy(statement ->
                  assertThat(statement)
                      .returns(List.of(IamAction.create("s3:ListBucket")), IamStatement::actions)
                      .returns(
                          List.of(IamResource.create(s3Arn(AWS_PARTITION, bucket, null))),
                          IamStatement::resources)
                      .satisfies(st ->
                          assertThat(st.conditions())
                              .containsExactly(
                                  IamCondition.builder()
                                      .operator(IamConditionOperator.STRING_LIKE)
                                      .key("s3:prefix")
                                      .value(escapedSpecialPath + "/*")
                                      .build())));

          assertThat(policy.statements())
              .anySatisfy(statement ->
                  assertThat(statement)
                      .returns(
                          List.of(
                              IamAction.create("s3:GetObject"),
                              IamAction.create("s3:GetObjectVersion")),
                          IamStatement::actions)
                      .returns(
                          List.of(
                              IamResource.create(s3Arn(AWS_PARTITION, bucket, escapedSpecialPath))),
                          IamStatement::resources));

          return ASSUME_ROLE_RESPONSE;
        });

    new AwsCredentialsStorageIntegration(
            stsClient,
            AwsStorageConfigurationInfo.builder()
                .addAllowedLocation(s3Path(bucket, warehouseKeyPrefix))
                .roleARN(roleARN)
                .externalId(externalId)
                .region("us-east-1")
                .build(),
            EMPTY_REALM_CONFIG)
        .getStorageAccessConfig(
            toGrants(Set.of(specialLocation), Set.of(specialLocation), Set.of(specialLocation)),
            Optional.empty(),
            CredentialVendingContext.empty());
  }

  @Test
  public void testGetSubscopedCredsInlinePolicyPreservesLiteralQuestionMarksInLocation() {
    StsClient stsClient = Mockito.mock(StsClient.class);
    String roleARN = "arn:aws:iam::012345678901:role/jdoe";
    String externalId = "externalId";
    String bucket = "bucket";
    String warehouseKeyPrefix = "path/to/warehouse";
    String specialLocation = "s3://bucket/" + warehouseKeyPrefix + "/ns?/tb?*";
    String escapedSpecialPath = "path/to/warehouse/ns${?}/tb${?}${*}";

    Mockito.when(stsClient.assumeRole(Mockito.isA(AssumeRoleRequest.class)))
        .thenAnswer(invocation -> {
          AssumeRoleRequest request = invocation.getArgument(0);
          IamPolicy policy = IamPolicy.fromJson(request.policy());

          assertThat(policy.statements())
              .anySatisfy(statement ->
                  assertThat(statement)
                      .returns(
                          List.of(
                              IamAction.create("s3:PutObject"),
                              IamAction.create("s3:DeleteObject"),
                              IamAction.create("s3:AbortMultipartUpload")),
                          IamStatement::actions)
                      .returns(
                          List.of(
                              IamResource.create(s3Arn(AWS_PARTITION, bucket, escapedSpecialPath))),
                          IamStatement::resources));

          assertThat(policy.statements())
              .anySatisfy(statement ->
                  assertThat(statement)
                      .returns(List.of(IamAction.create("s3:ListBucket")), IamStatement::actions)
                      .returns(
                          List.of(IamResource.create(s3Arn(AWS_PARTITION, bucket, null))),
                          IamStatement::resources)
                      .satisfies(st ->
                          assertThat(st.conditions())
                              .containsExactly(
                                  IamCondition.builder()
                                      .operator(IamConditionOperator.STRING_LIKE)
                                      .key("s3:prefix")
                                      .value(escapedSpecialPath + "/*")
                                      .build())));

          assertThat(policy.statements())
              .anySatisfy(statement ->
                  assertThat(statement)
                      .returns(
                          List.of(
                              IamAction.create("s3:GetObject"),
                              IamAction.create("s3:GetObjectVersion")),
                          IamStatement::actions)
                      .returns(
                          List.of(
                              IamResource.create(s3Arn(AWS_PARTITION, bucket, escapedSpecialPath))),
                          IamStatement::resources));

          return ASSUME_ROLE_RESPONSE;
        });

    new AwsCredentialsStorageIntegration(
            stsClient,
            AwsStorageConfigurationInfo.builder()
                .addAllowedLocation(s3Path(bucket, warehouseKeyPrefix))
                .roleARN(roleARN)
                .externalId(externalId)
                .region("us-east-1")
                .build(),
            EMPTY_REALM_CONFIG)
        .getStorageAccessConfig(
            toGrants(Set.of(specialLocation), Set.of(specialLocation), Set.of(specialLocation)),
            Optional.empty(),
            CredentialVendingContext.empty());
  }

  @ParameterizedTest
  @CsvSource({
    "plain, plain",
    "'*', '${*}'",
    "'?', '${?}'",
    "'$', '${$}'",
    "'abc $ def * ghi ? jkl', 'abc ${$} def ${*} ghi ${?} jkl'",
    "'path/*/file', 'path/${*}/file'",
    "'path/?/file', 'path/${?}/file'",
    "'path/$/file', 'path/${$}/file'",
    "'*?$', '${*}${?}${$}'",
    "'path/*?$/$?*/file', 'path/${*}${?}${$}/${$}${?}${*}/file'",
  })
  public void testEscapeIamGlobLiteral(String input, String expectedOutput) {
    assertThat(AwsCredentialsStorageIntegration.escapeIamGlobLiteral(input))
        .isEqualTo(expectedOutput);
  }

  @Test
  public void testGetSubscopedCredsInlinePolicyWithoutList() {
    StsClient stsClient = Mockito.mock(StsClient.class);
    String roleARN = "arn:aws:iam::012345678901:role/jdoe";
    String externalId = "externalId";
    String bucket = "bucket";
    String warehouseKeyPrefix = "path/to/warehouse";
    String firstPath = warehouseKeyPrefix + "/namespace/table";
    String secondPath = warehouseKeyPrefix + "/oldnamespace/table";
    Mockito.when(stsClient.assumeRole(Mockito.isA(AssumeRoleRequest.class)))
        .thenAnswer(invocation -> {
          assertThat(invocation.getArguments()[0])
              .isInstanceOf(AssumeRoleRequest.class)
              .asInstanceOf(InstanceOfAssertFactories.type(AssumeRoleRequest.class))
              .extracting(AssumeRoleRequest::policy)
              .extracting(IamPolicy::fromJson)
              .satisfies(policy -> {
                assertThat(policy)
                    .extracting(IamPolicy::statements)
                    .asInstanceOf(InstanceOfAssertFactories.list(IamStatement.class))
                    .hasSize(3)
                    .satisfiesExactly(
                        statement ->
                            assertThat(statement)
                                .returns(IamEffect.ALLOW, IamStatement::effect)
                                .returns(
                                    List.of(
                                        IamResource.create(
                                            s3Arn(AWS_PARTITION, bucket, firstPath))),
                                    IamStatement::resources)
                                .returns(
                                    List.of(
                                        IamAction.create("s3:PutObject"),
                                        IamAction.create("s3:DeleteObject"),
                                        IamAction.create("s3:AbortMultipartUpload")),
                                    IamStatement::actions),
                        statement ->
                            assertThat(statement)
                                .returns(IamEffect.ALLOW, IamStatement::effect)
                                .satisfies(st ->
                                    assertThat(st.resources())
                                        .contains(
                                            IamResource.create(s3Arn(AWS_PARTITION, bucket, null))))
                                .returns(
                                    List.of(IamAction.create("s3:GetBucketLocation")),
                                    IamStatement::actions),
                        statement ->
                            assertThat(statement)
                                .returns(IamEffect.ALLOW, IamStatement::effect)
                                .satisfies(st ->
                                    assertThat(st.resources())
                                        .containsExactlyInAnyOrder(
                                            IamResource.create(
                                                s3Arn(AWS_PARTITION, bucket, firstPath)),
                                            IamResource.create(
                                                s3Arn(AWS_PARTITION, bucket, secondPath))))
                                .returns(
                                    List.of(
                                        IamAction.create("s3:GetObject"),
                                        IamAction.create("s3:GetObjectVersion")),
                                    IamStatement::actions));
              });
          return ASSUME_ROLE_RESPONSE;
        });
    AwsStorageConfigurationInfo config =
        AwsStorageConfigurationInfo.builder()
            .addAllowedLocation(s3Path(bucket, warehouseKeyPrefix))
            .roleARN(roleARN)
            .externalId(externalId)
            .region("us-east-2")
            .build();
    StorageAccessConfig storageAccessConfig =
        new AwsCredentialsStorageIntegration(stsClient, config, EMPTY_REALM_CONFIG)
            .getStorageAccessConfig(
                toGrants(
                    Set.of(s3Path(bucket, firstPath), s3Path(bucket, secondPath)),
                    Set.of(),
                    Set.of(s3Path(bucket, firstPath))),
                Optional.empty(),
                CredentialVendingContext.empty());
    assertThat(storageAccessConfig.credentials())
        .isNotEmpty()
        .containsEntry(StorageAccessProperty.AWS_TOKEN.getPropertyName(), "sess")
        .containsEntry(StorageAccessProperty.AWS_KEY_ID.getPropertyName(), "accessKey")
        .containsEntry(StorageAccessProperty.AWS_SECRET_KEY.getPropertyName(), "secretKey")
        .containsEntry(
            StorageAccessProperty.AWS_SESSION_TOKEN_EXPIRES_AT_MS.getPropertyName(),
            String.valueOf(EXPIRE_TIME.toEpochMilli()));
  }

  @ParameterizedTest
  @ValueSource(strings = {AWS_PARTITION, "aws-cn", "aws-us-gov"})
  public void testGetSubscopedCredsInlinePolicyWithoutWrites(String awsPartition) {
    StsClient stsClient = Mockito.mock(StsClient.class);
    String roleARN = iamRoleArn(awsPartition);
    String externalId = "externalId";
    String bucket = "bucket";
    String warehouseKeyPrefix = "path/to/warehouse";
    String firstPath = warehouseKeyPrefix + "/namespace/table";
    String secondPath = warehouseKeyPrefix + "/oldnamespace/table";
    String region = regionForPartition(awsPartition);
    String accountId = "012345678901";
    Mockito.when(stsClient.assumeRole(Mockito.isA(AssumeRoleRequest.class)))
        .thenAnswer(invocation -> {
          assertThat(invocation.getArguments()[0])
              .isInstanceOf(AssumeRoleRequest.class)
              .asInstanceOf(InstanceOfAssertFactories.type(AssumeRoleRequest.class))
              .extracting(AssumeRoleRequest::policy)
              .extracting(IamPolicy::fromJson)
              .satisfies(policy -> {
                assertThat(policy)
                    .extracting(IamPolicy::statements)
                    .asInstanceOf(InstanceOfAssertFactories.list(IamStatement.class))
                    .hasSize(4)
                    .satisfiesExactly(
                        statement ->
                            assertThat(statement)
                                .returns(IamEffect.ALLOW, IamStatement::effect)
                                .returns(
                                    List.of(
                                        IamAction.create("kms:DescribeKey"),
                                        IamAction.create("kms:Decrypt")),
                                    IamStatement::actions)
                                .returns(
                                    List.of(
                                        IamResource.create(
                                            kmsWildcardArn(awsPartition, region, accountId))),
                                    IamStatement::resources),
                        statement ->
                            assertThat(statement)
                                .returns(IamEffect.ALLOW, IamStatement::effect)
                                .returns(
                                    List.of(IamResource.create(s3Arn(awsPartition, bucket, null))),
                                    IamStatement::resources)
                                .returns(
                                    List.of(IamAction.create("s3:ListBucket")),
                                    IamStatement::actions),
                        statement ->
                            assertThat(statement)
                                .returns(IamEffect.ALLOW, IamStatement::effect)
                                .satisfies(st ->
                                    assertThat(st.resources())
                                        .contains(
                                            IamResource.create(s3Arn(awsPartition, bucket, null))))
                                .returns(
                                    List.of(IamAction.create("s3:GetBucketLocation")),
                                    IamStatement::actions),
                        statement ->
                            assertThat(statement)
                                .returns(IamEffect.ALLOW, IamStatement::effect)
                                .satisfies(st ->
                                    assertThat(st.resources())
                                        .containsExactlyInAnyOrder(
                                            IamResource.create(
                                                s3Arn(awsPartition, bucket, firstPath)),
                                            IamResource.create(
                                                s3Arn(awsPartition, bucket, secondPath))))
                                .returns(
                                    List.of(
                                        IamAction.create("s3:GetObject"),
                                        IamAction.create("s3:GetObjectVersion")),
                                    IamStatement::actions));
              });
          return ASSUME_ROLE_RESPONSE;
        });
    AwsStorageConfigurationInfo config =
        AwsStorageConfigurationInfo.builder()
            .addAllowedLocation(s3Path(bucket, warehouseKeyPrefix))
            .roleARN(roleARN)
            .externalId(externalId)
            .region(region)
            .build();
    StorageAccessConfig storageAccessConfig =
        new AwsCredentialsStorageIntegration(stsClient, config, EMPTY_REALM_CONFIG)
            .getStorageAccessConfig(
                toGrants(
                    Set.of(s3Path(bucket, firstPath), s3Path(bucket, secondPath)),
                    Set.of(s3Path(bucket, firstPath), s3Path(bucket, secondPath)),
                    Set.of()),
                Optional.empty(),
                CredentialVendingContext.empty());
    assertThat(storageAccessConfig.credentials())
        .isNotEmpty()
        .containsEntry(StorageAccessProperty.AWS_TOKEN.getPropertyName(), "sess")
        .containsEntry(StorageAccessProperty.AWS_KEY_ID.getPropertyName(), "accessKey")
        .containsEntry(StorageAccessProperty.AWS_SECRET_KEY.getPropertyName(), "secretKey")
        .containsEntry(
            StorageAccessProperty.AWS_SESSION_TOKEN_EXPIRES_AT_MS.getPropertyName(),
            String.valueOf(EXPIRE_TIME.toEpochMilli()));
  }

  @ParameterizedTest
  @ValueSource(strings = {AWS_PARTITION, "aws-cn", "aws-us-gov"})
  public void testGetSubscopedCredsInlinePolicyWithEmptyReadAndWrite(String awsPartition) {
    StsClient stsClient = Mockito.mock(StsClient.class);
    String roleARN = iamRoleArn(awsPartition);
    String externalId = "externalId";
    String bucket = "bucket";
    String warehouseKeyPrefix = "path/to/warehouse";
    String region = regionForPartition(awsPartition);
    String accountId = "012345678901";
    Mockito.when(stsClient.assumeRole(Mockito.isA(AssumeRoleRequest.class)))
        .thenAnswer(invocation -> {
          assertThat(invocation.getArguments()[0])
              .isInstanceOf(AssumeRoleRequest.class)
              .asInstanceOf(InstanceOfAssertFactories.type(AssumeRoleRequest.class))
              .extracting(AssumeRoleRequest::policy)
              .extracting(IamPolicy::fromJson)
              .satisfies(policy -> {
                assertThat(policy)
                    .extracting(IamPolicy::statements)
                    .asInstanceOf(InstanceOfAssertFactories.list(IamStatement.class))
                    .hasSize(1)
                    .satisfiesExactlyInAnyOrder(statement ->
                        assertThat(statement)
                            .returns(IamEffect.ALLOW, IamStatement::effect)
                            .returns(
                                List.of(
                                    IamAction.create("kms:DescribeKey"),
                                    IamAction.create("kms:Decrypt")),
                                IamStatement::actions)
                            .returns(
                                List.of(
                                    IamResource.create(
                                        kmsWildcardArn(awsPartition, region, accountId))),
                                IamStatement::resources));
              });
          return ASSUME_ROLE_RESPONSE;
        });
    AwsStorageConfigurationInfo config =
        AwsStorageConfigurationInfo.builder()
            .addAllowedLocation(s3Path(bucket, warehouseKeyPrefix))
            .roleARN(roleARN)
            .externalId(externalId)
            .region(region)
            .build();
    StorageAccessConfig storageAccessConfig =
        new AwsCredentialsStorageIntegration(stsClient, config, EMPTY_REALM_CONFIG)
            .getStorageAccessConfig(
                toGrants(Set.of(), Set.of(), Set.of()),
                Optional.empty(),
                CredentialVendingContext.empty());
    assertThat(storageAccessConfig.credentials())
        .isNotEmpty()
        .containsEntry(StorageAccessProperty.AWS_TOKEN.getPropertyName(), "sess")
        .containsEntry(StorageAccessProperty.AWS_KEY_ID.getPropertyName(), "accessKey")
        .containsEntry(StorageAccessProperty.AWS_SECRET_KEY.getPropertyName(), "secretKey")
        .containsEntry(
            StorageAccessProperty.AWS_SESSION_TOKEN_EXPIRES_AT_MS.getPropertyName(),
            String.valueOf(EXPIRE_TIME.toEpochMilli()));
  }

  @ParameterizedTest
  @ValueSource(strings = {AWS_PARTITION, "aws-cn", "aws-us-gov"})
  public void testClientRegion(String awsPartition) {
    StsClient stsClient = Mockito.mock(StsClient.class);
    String roleARN = "arn:aws:iam::012345678901:role/jdoe".replaceFirst("aws", awsPartition);
    String externalId = "externalId";
    String bucket = "bucket";
    String warehouseKeyPrefix = "path/to/warehouse";
    String clientRegion = "test-region";
    Mockito.when(stsClient.assumeRole(Mockito.isA(AssumeRoleRequest.class)))
        .thenAnswer(invocation -> {
          return ASSUME_ROLE_RESPONSE;
        });
    AwsStorageConfigurationInfo config =
        AwsStorageConfigurationInfo.builder()
            .addAllowedLocation(s3Path(bucket, warehouseKeyPrefix))
            .roleARN(roleARN)
            .externalId(externalId)
            .region(clientRegion)
            .build();
    switch (awsPartition) {
      case "aws-cn":
      case AWS_PARTITION:
      case "aws-us-gov":
        StorageAccessConfig storageAccessConfig =
            new AwsCredentialsStorageIntegration(stsClient, config, EMPTY_REALM_CONFIG)
                .getStorageAccessConfig(
                    toGrants(Set.of(), Set.of(), Set.of()),
                    Optional.empty(),
                    CredentialVendingContext.empty());
        assertThat(storageAccessConfig.credentials())
            .containsEntry(StorageAccessProperty.AWS_TOKEN.getPropertyName(), "sess")
            .containsEntry(StorageAccessProperty.AWS_KEY_ID.getPropertyName(), "accessKey")
            .containsEntry(StorageAccessProperty.AWS_SECRET_KEY.getPropertyName(), "secretKey")
            .doesNotContainKey(StorageAccessProperty.CLIENT_REGION.getPropertyName());
        break;
      default:
        throw new IllegalArgumentException("Unknown aws partition: " + awsPartition);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {AWS_PARTITION, "aws-cn", "aws-us-gov"})
  public void testNoClientRegion(String awsPartition) {
    StsClient stsClient = Mockito.mock(StsClient.class);
    String roleARN = "arn:aws:iam::012345678901:role/jdoe".replaceFirst("aws", awsPartition);
    String externalId = "externalId";
    String bucket = "bucket";
    String warehouseKeyPrefix = "path/to/warehouse";
    Mockito.when(stsClient.assumeRole(Mockito.isA(AssumeRoleRequest.class)))
        .thenAnswer(invocation -> {
          return ASSUME_ROLE_RESPONSE;
        });
    AwsStorageConfigurationInfo config =
        AwsStorageConfigurationInfo.builder()
            .addAllowedLocation(s3Path(bucket, warehouseKeyPrefix))
            .roleARN(roleARN)
            .externalId(externalId)
            .build();
    switch (awsPartition) {
      case AWS_PARTITION:
      case "aws-cn":
        StorageAccessConfig storageAccessConfig =
            new AwsCredentialsStorageIntegration(stsClient, config, EMPTY_REALM_CONFIG)
                .getStorageAccessConfig(
                    toGrants(Set.of(), Set.of(), Set.of()),
                    Optional.empty(),
                    CredentialVendingContext.empty());
        assertThat(storageAccessConfig.credentials())
            .isNotEmpty()
            .doesNotContainKey(StorageAccessProperty.CLIENT_REGION.getPropertyName());
        break;
      case "aws-us-gov":
        Assertions.assertThatThrownBy(() ->
                new AwsCredentialsStorageIntegration(stsClient, config, EMPTY_REALM_CONFIG)
                    .getStorageAccessConfig(
                        toGrants(Set.of(), Set.of(), Set.of()),
                        Optional.empty(),
                        CredentialVendingContext.empty()))
            .isInstanceOf(IllegalArgumentException.class);
        break;
      default:
        throw new IllegalArgumentException("Unknown aws partition: " + awsPartition);
    }
  }

  @Test
  public void testKmsUnavailablePolicyLogic() {
    StsClient stsClient = Mockito.mock(StsClient.class);
    String roleARN = "arn:aws:iam::012345678901:role/jdoe";
    String externalId = "externalId";
    String bucket = "bucket";
    String warehouseKeyPrefix = "path/to/warehouse";
    String region = "us-east-2";
    String encryptionKey =
        "arn:aws:kms:us-east-1:012345678901:key/aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
    // Test with kmsUnavailable=true and write permissions - should NOT add KMS policies
    Mockito.when(stsClient.assumeRole(Mockito.isA(AssumeRoleRequest.class)))
        .thenAnswer(invocation -> {
          AssumeRoleRequest request = invocation.getArgument(0);
          IamPolicy policy = IamPolicy.fromJson(request.policy());
          assertThat(policy.statements())
              .noneMatch(stmt ->
                  stmt.actions().stream().anyMatch(action -> action.value().startsWith("kms:")));
          return ASSUME_ROLE_RESPONSE;
        });

    AwsStorageConfigurationInfo configWithKmsUnavailable =
        AwsStorageConfigurationInfo.builder()
            .addAllowedLocation(s3Path(bucket, warehouseKeyPrefix))
            .roleARN(roleARN)
            .externalId(externalId)
            .region(region)
            .encryptionKeys(List.of(encryptionKey))
            .kmsUnavailable(true)
            .build();
    new AwsCredentialsStorageIntegration(stsClient, configWithKmsUnavailable, EMPTY_REALM_CONFIG)
        .getStorageAccessConfig(
            toGrants(
                Set.of(s3Path(bucket, warehouseKeyPrefix + "/table")),
                Set.of(s3Path(bucket, warehouseKeyPrefix + "/table")),
                Set.of(s3Path(bucket, warehouseKeyPrefix + "/table"))),
            Optional.empty(),
            CredentialVendingContext.empty());

    // Test with kmsUnavailable=true and read-only permissions - should NOT add KMS policies
    Mockito.reset(stsClient);
    Mockito.when(stsClient.assumeRole(Mockito.isA(AssumeRoleRequest.class)))
        .thenAnswer(invocation -> {
          AssumeRoleRequest request = invocation.getArgument(0);
          IamPolicy policy = IamPolicy.fromJson(request.policy());
          assertThat(policy.statements())
              .noneMatch(stmt ->
                  stmt.actions().stream().anyMatch(action -> action.value().startsWith("kms:")));
          return ASSUME_ROLE_RESPONSE;
        });

    AwsStorageConfigurationInfo configWithKmsUnavailableReadOnly =
        AwsStorageConfigurationInfo.builder()
            .addAllowedLocation(s3Path(bucket, warehouseKeyPrefix))
            .roleARN(roleARN)
            .externalId(externalId)
            .region(region)
            .kmsUnavailable(true)
            .build();
    new AwsCredentialsStorageIntegration(
            stsClient, configWithKmsUnavailableReadOnly, EMPTY_REALM_CONFIG)
        .getStorageAccessConfig(
            toGrants(
                Set.of(s3Path(bucket, warehouseKeyPrefix + "/table")),
                Set.of(s3Path(bucket, warehouseKeyPrefix + "/table")),
                Set.of()),
            Optional.empty(),
            CredentialVendingContext.empty());
  }

  @Test
  public void testKmsKeyPolicyLogic() {
    StsClient stsClient = Mockito.mock(StsClient.class);
    String roleARN = "arn:aws:iam::012345678901:role/jdoe";
    String externalId = "externalId";
    String bucket = "bucket";
    String warehouseKeyPrefix = "path/to/warehouse";
    String region = "us-east-1";
    String accountId = "012345678901";
    String writeKmsKey =
        "arn:aws:kms:us-east-1:012345678901:key/aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
    List<String> encryptionKeys =
        List.of(
            "arn:aws:kms:us-east-1:012345678901:key/11111111-1111-1111-1111-111111111111",
            "arn:aws:kms:us-east-1:012345678901:key/22222222-2222-2222-2222-222222222222");
    List<String> decryptionKeys =
        List.of(
            encryptionKeys.get(0),
            "arn:aws:kms:us-east-1:012345678901:key/33333333-3333-3333-3333-333333333333",
            "arn:aws:kms:us-east-1:012345678901:key/44444444-4444-4444-4444-444444444444");

    // Test with an encryption key and write permissions
    Mockito.when(stsClient.assumeRole(Mockito.isA(AssumeRoleRequest.class)))
        .thenAnswer(invocation -> {
          AssumeRoleRequest request = invocation.getArgument(0);
          IamPolicy policy = IamPolicy.fromJson(request.policy());

          // Verify encryption and decryption permissions are granted to the encryption key
          assertThat(policy.statements())
              .anySatisfy(stmt -> {
                assertThat(stmt.actions())
                    .containsExactlyInAnyOrder(
                        IamAction.create("kms:GenerateDataKeyWithoutPlaintext"),
                        IamAction.create("kms:GenerateDataKey"),
                        IamAction.create("kms:Encrypt"),
                        IamAction.create("kms:DescribeKey"),
                        IamAction.create("kms:Decrypt"));
                assertThat(stmt.resources()).containsExactly(IamResource.create(writeKmsKey));
              });

          return ASSUME_ROLE_RESPONSE;
        });

    AwsStorageConfigurationInfo configWithEncryptionKey =
        AwsStorageConfigurationInfo.builder()
            .addAllowedLocation(s3Path(bucket, warehouseKeyPrefix))
            .roleARN(roleARN)
            .externalId(externalId)
            .region(region)
            .encryptionKeys(List.of(writeKmsKey))
            .build();
    new AwsCredentialsStorageIntegration(stsClient, configWithEncryptionKey, EMPTY_REALM_CONFIG)
        .getStorageAccessConfig(
            toGrants(
                Set.of(s3Path(bucket, warehouseKeyPrefix + "/table")),
                Set.of(s3Path(bucket, warehouseKeyPrefix + "/table")),
                Set.of(s3Path(bucket, warehouseKeyPrefix + "/table"))),
            Optional.empty(),
            CredentialVendingContext.empty());

    // Test with encryption keys and read-only permissions
    Mockito.reset(stsClient);
    Mockito.when(stsClient.assumeRole(Mockito.isA(AssumeRoleRequest.class)))
        .thenAnswer(invocation -> {
          AssumeRoleRequest request = invocation.getArgument(0);
          IamPolicy policy = IamPolicy.fromJson(request.policy());

          // Verify KMS statement exists with read-only permissions
          assertThat(policy.statements())
              .anySatisfy(stmt -> {
                assertThat(stmt.actions())
                    .containsAll(
                        List.of(
                            IamAction.create("kms:DescribeKey"), IamAction.create("kms:Decrypt")));
                assertThat(stmt.actions())
                    .doesNotContainAnyElementsOf(
                        List.of(
                            IamAction.create("kms:Encrypt"),
                            IamAction.create("kms:GenerateDataKey"),
                            IamAction.create("kms:GenerateDataKeyWithoutPlaintext")));
                assertThat(stmt.resources())
                    .containsExactlyInAnyOrder(
                        IamResource.create(encryptionKeys.get(0)),
                        IamResource.create(encryptionKeys.get(1)));
              });

          return ASSUME_ROLE_RESPONSE;
        });

    AwsStorageConfigurationInfo configWithEncryptionKeys =
        AwsStorageConfigurationInfo.builder()
            .addAllowedLocation(s3Path(bucket, warehouseKeyPrefix))
            .roleARN(roleARN)
            .externalId(externalId)
            .region(region)
            .encryptionKeys(encryptionKeys)
            .build();
    new AwsCredentialsStorageIntegration(stsClient, configWithEncryptionKeys, EMPTY_REALM_CONFIG)
        .getStorageAccessConfig(
            toGrants(
                Set.of(s3Path(bucket, warehouseKeyPrefix + "/table")),
                Set.of(s3Path(bucket, warehouseKeyPrefix + "/table")),
                Set.of()),
            Optional.empty(),
            CredentialVendingContext.empty());

    // Test that encryption keys include decryption actions and are omitted from the separate
    // decryption statement
    Mockito.reset(stsClient);
    Mockito.when(stsClient.assumeRole(Mockito.isA(AssumeRoleRequest.class)))
        .thenAnswer(invocation -> {
          AssumeRoleRequest request = invocation.getArgument(0);
          IamPolicy policy = IamPolicy.fromJson(request.policy());

          assertThat(policy.statements())
              .anySatisfy(stmt -> {
                assertThat(stmt.resources())
                    .containsExactlyInAnyOrder(
                        IamResource.create(encryptionKeys.get(0)),
                        IamResource.create(encryptionKeys.get(1)));
                assertThat(stmt.actions())
                    .containsExactlyInAnyOrder(
                        IamAction.create("kms:Encrypt"),
                        IamAction.create("kms:GenerateDataKey"),
                        IamAction.create("kms:GenerateDataKeyWithoutPlaintext"),
                        IamAction.create("kms:DescribeKey"),
                        IamAction.create("kms:Decrypt"));
              })
              .anySatisfy(stmt -> {
                assertThat(stmt.resources())
                    .containsExactlyInAnyOrder(
                        IamResource.create(decryptionKeys.get(1)),
                        IamResource.create(decryptionKeys.get(2)));
                assertThat(stmt.actions())
                    .containsExactlyInAnyOrder(
                        IamAction.create("kms:DescribeKey"), IamAction.create("kms:Decrypt"));
              });

          return ASSUME_ROLE_RESPONSE;
        });

    AwsStorageConfigurationInfo configWithDecryptionKeys =
        AwsStorageConfigurationInfo.builder()
            .addAllowedLocation(s3Path(bucket, warehouseKeyPrefix))
            .roleARN(roleARN)
            .externalId(externalId)
            .region(region)
            .encryptionKeys(encryptionKeys)
            .decryptionKeys(decryptionKeys)
            .build();
    new AwsCredentialsStorageIntegration(stsClient, configWithDecryptionKeys, EMPTY_REALM_CONFIG)
        .getStorageAccessConfig(
            toGrants(
                Set.of(s3Path(bucket, warehouseKeyPrefix + "/table")),
                Set.of(s3Path(bucket, warehouseKeyPrefix + "/table")),
                Set.of(s3Path(bucket, warehouseKeyPrefix + "/table"))),
            Optional.empty(),
            CredentialVendingContext.empty());
    Mockito.verify(stsClient).assumeRole(Mockito.isA(AssumeRoleRequest.class));

    // Test with no KMS keys and read-only (should add wildcard KMS access)
    Mockito.reset(stsClient);
    Mockito.when(stsClient.assumeRole(Mockito.isA(AssumeRoleRequest.class)))
        .thenAnswer(invocation -> {
          AssumeRoleRequest request = invocation.getArgument(0);
          IamPolicy policy = IamPolicy.fromJson(request.policy());

          // Verify wildcard KMS statement exists
          assertThat(policy.statements())
              .anySatisfy(stmt -> {
                assertThat(stmt.resources())
                    .contains(IamResource.create(kmsWildcardArn(AWS_PARTITION, region, accountId)));
              });

          return ASSUME_ROLE_RESPONSE;
        });

    AwsStorageConfigurationInfo configNoKmsReadOnly =
        AwsStorageConfigurationInfo.builder()
            .addAllowedLocation(s3Path(bucket, warehouseKeyPrefix))
            .roleARN(roleARN)
            .externalId(externalId)
            .region(region)
            .build();
    new AwsCredentialsStorageIntegration(stsClient, configNoKmsReadOnly, EMPTY_REALM_CONFIG)
        .getStorageAccessConfig(
            toGrants(
                Set.of(s3Path(bucket, warehouseKeyPrefix + "/table")),
                Set.of(s3Path(bucket, warehouseKeyPrefix + "/table")),
                Set.of()),
            Optional.empty(),
            CredentialVendingContext.empty());

    // Test with no KMS keys and write permissions (should not add KMS statement)
    Mockito.reset(stsClient);
    Mockito.when(stsClient.assumeRole(Mockito.isA(AssumeRoleRequest.class)))
        .thenAnswer(invocation -> {
          AssumeRoleRequest request = invocation.getArgument(0);
          IamPolicy policy = IamPolicy.fromJson(request.policy());

          // Verify no KMS statement exists
          assertThat(policy.statements())
              .noneMatch(stmt ->
                  stmt.actions().stream().anyMatch(action -> action.value().startsWith("kms:")));

          return ASSUME_ROLE_RESPONSE;
        });

    AwsStorageConfigurationInfo configNoKmsWrite =
        AwsStorageConfigurationInfo.builder()
            .addAllowedLocation(s3Path(bucket, warehouseKeyPrefix))
            .roleARN(roleARN)
            .externalId(externalId)
            .region(region)
            .build();
    new AwsCredentialsStorageIntegration(stsClient, configNoKmsWrite, EMPTY_REALM_CONFIG)
        .getStorageAccessConfig(
            toGrants(
                Set.of(s3Path(bucket, warehouseKeyPrefix + "/table")),
                Set.of(s3Path(bucket, warehouseKeyPrefix + "/table")),
                Set.of(s3Path(bucket, warehouseKeyPrefix + "/table"))),
            Optional.empty(),
            CredentialVendingContext.empty());
  }

  @Test
  public void testGetSubscopedCredsLongPrincipalName() {
    StsClient stsClient = Mockito.mock(StsClient.class);
    String roleARN = "arn:aws:iam::012345678901:role/jdoe";
    String externalId = "externalId";
    String longName =
        "very-long-principal-name-that-exceeds-the-maximum-allowed-length-of-64-characters";

    Mockito.when(stsClient.assumeRole(Mockito.isA(AssumeRoleRequest.class)))
        .thenAnswer(invocation -> {
          assertThat(invocation.getArguments()[0])
              .isInstanceOf(AssumeRoleRequest.class)
              .asInstanceOf(InstanceOfAssertFactories.type(AssumeRoleRequest.class))
              .returns(externalId, AssumeRoleRequest::externalId)
              .returns(roleARN, AssumeRoleRequest::roleArn)
              .returns(
                  "polaris-very-long-principal-name-that-exceeds-the-maximum-allowe",
                  AssumeRoleRequest::roleSessionName);
          return ASSUME_ROLE_RESPONSE;
        });
    String warehouseDir = "s3://bucket/path/to/warehouse";
    AwsStorageConfigurationInfo config =
        AwsStorageConfigurationInfo.builder()
            .addAllowedLocation(warehouseDir)
            .roleARN(roleARN)
            .externalId(externalId)
            .build();
    new AwsCredentialsStorageIntegration(stsClient, config, PRINCIPAL_INCLUDER_REALM_CONFIG)
        .getStorageAccessConfig(
            toGrants(
                Set.of(warehouseDir + "/namespace/table"),
                Set.of(warehouseDir + "/namespace/table"),
                Set.of(warehouseDir + "/namespace/table")),
            Optional.of("/namespace/table/credentials"),
            CredentialVendingContext.builder().principalName(Optional.of(longName)).build());
  }

  @Test
  public void testGetSubscopedCredsPrincipalNameWithInvalidCharacters() {
    StsClient stsClient = Mockito.mock(StsClient.class);
    String roleARN = "arn:aws:iam::012345678901:role/jdoe";
    String externalId = "externalId";
    // Principal name with spaces and parentheses - invalid for AWS STS
    String invalidName = "Invalid Principal (local)";

    Mockito.when(stsClient.assumeRole(Mockito.isA(AssumeRoleRequest.class)))
        .thenAnswer(invocation -> {
          assertThat(invocation.getArguments()[0])
              .isInstanceOf(AssumeRoleRequest.class)
              .asInstanceOf(InstanceOfAssertFactories.type(AssumeRoleRequest.class))
              .returns(externalId, AssumeRoleRequest::externalId)
              .returns(roleARN, AssumeRoleRequest::roleArn)
              // Spaces and parentheses should be replaced with underscores
              .returns("polaris-Invalid_Principal__local_", AssumeRoleRequest::roleSessionName);
          return ASSUME_ROLE_RESPONSE;
        });
    String warehouseDir = "s3://bucket/path/to/warehouse";
    AwsStorageConfigurationInfo config =
        AwsStorageConfigurationInfo.builder()
            .addAllowedLocation(warehouseDir)
            .roleARN(roleARN)
            .externalId(externalId)
            .build();
    new AwsCredentialsStorageIntegration(stsClient, config, PRINCIPAL_INCLUDER_REALM_CONFIG)
        .getStorageAccessConfig(
            toGrants(
                Set.of(warehouseDir + "/namespace/table"),
                Set.of(warehouseDir + "/namespace/table"),
                Set.of(warehouseDir + "/namespace/table")),
            Optional.of("/namespace/table/credentials"),
            CredentialVendingContext.builder().principalName(Optional.of(invalidName)).build());
  }

  @Test
  public void testGetSubscopedCredsPrincipalNameWithSpecialCharacters() {
    StsClient stsClient = Mockito.mock(StsClient.class);
    String roleARN = "arn:aws:iam::012345678901:role/jdoe";
    String externalId = "externalId";
    // Principal name with slashes and colons
    String specialName = "service/account:readonly";

    Mockito.when(stsClient.assumeRole(Mockito.isA(AssumeRoleRequest.class)))
        .thenAnswer(invocation -> {
          assertThat(invocation.getArguments()[0])
              .isInstanceOf(AssumeRoleRequest.class)
              .asInstanceOf(InstanceOfAssertFactories.type(AssumeRoleRequest.class))
              .returns(externalId, AssumeRoleRequest::externalId)
              .returns(roleARN, AssumeRoleRequest::roleArn)
              // Slashes and colons should be replaced with underscores
              .returns("polaris-service_account_readonly", AssumeRoleRequest::roleSessionName);
          return ASSUME_ROLE_RESPONSE;
        });
    String warehouseDir = "s3://bucket/path/to/warehouse";
    AwsStorageConfigurationInfo config =
        AwsStorageConfigurationInfo.builder()
            .addAllowedLocation(warehouseDir)
            .roleARN(roleARN)
            .externalId(externalId)
            .build();
    new AwsCredentialsStorageIntegration(stsClient, config, PRINCIPAL_INCLUDER_REALM_CONFIG)
        .getStorageAccessConfig(
            toGrants(
                Set.of(warehouseDir + "/namespace/table"),
                Set.of(warehouseDir + "/namespace/table"),
                Set.of(warehouseDir + "/namespace/table")),
            Optional.of("/namespace/table/credentials"),
            CredentialVendingContext.builder().principalName(Optional.of(specialName)).build());
  }

  private static @NonNull String s3Arn(String partition, String bucket, String keyPrefix) {
    String bucketArn = "arn:" + partition + ":s3:::" + bucket;
    if (keyPrefix == null) {
      return bucketArn;
    }
    return bucketArn + "/" + keyPrefix + "/*";
  }

  private static @NonNull String s3Path(String bucket, String keyPrefix) {
    return "s3://" + bucket + "/" + keyPrefix;
  }

  private static String iamRoleArn(String partition) {
    return "arn:" + partition + ":iam::012345678901:role/jdoe";
  }

  private static String kmsWildcardArn(String partition, String region, String accountId) {
    return String.format("arn:%s:kms:%s:%s:key/*", partition, region, accountId);
  }

  private static String regionForPartition(String partition) {
    return switch (partition) {
      case AWS_PARTITION -> "us-east-2";
      case "aws-cn" -> "cn-north-1";
      case "aws-us-gov" -> "us-gov-west-1";
      default -> throw new IllegalArgumentException("Unknown aws partition: " + partition);
    };
  }

  // Tests for AWS STS Session Tags functionality

  @Test
  public void testSessionTagsIncludedWhenFeatureEnabled() {
    StsClient stsClient = Mockito.mock(StsClient.class);
    String roleARN = "arn:aws:iam::012345678901:role/jdoe";
    String externalId = "externalId";
    String bucket = "bucket";
    String warehouseKeyPrefix = "path/to/warehouse";

    // Create a realm config with session tags enabled
    RealmConfig sessionTagsEnabledConfig = SESSION_TAGS_ENABLED_CONFIG;

    ArgumentCaptor<AssumeRoleRequest> requestCaptor =
        ArgumentCaptor.forClass(AssumeRoleRequest.class);
    Mockito.when(stsClient.assumeRole(requestCaptor.capture())).thenReturn(ASSUME_ROLE_RESPONSE);

    // Roles are included in context (not extracted from principal) to be part of cache key.
    // Note: traceId is NOT set because INCLUDE_TRACE_ID_IN_SESSION_TAGS is disabled (default).
    // In production, StorageAccessConfigProvider only populates traceId when that flag is enabled.
    CredentialVendingContext context =
        CredentialVendingContext.builder()
            .principalName(Optional.of("test-principal"))
            .catalogName(Optional.of("test-catalog"))
            .namespace(Optional.of("db.schema"))
            .tableName(Optional.of("my_table"))
            .activatedRoles(List.of("admin", "reader"))
            .build();

    AwsStorageConfigurationInfo config =
        AwsStorageConfigurationInfo.builder()
            .addAllowedLocation(s3Path(bucket, warehouseKeyPrefix))
            .roleARN(roleARN)
            .externalId(externalId)
            .build();
    new AwsCredentialsStorageIntegration(stsClient, config, SESSION_TAGS_ENABLED_CONFIG)
        .getStorageAccessConfig(
            toGrants(
                Set.of(s3Path(bucket, warehouseKeyPrefix)),
                Set.of(s3Path(bucket, warehouseKeyPrefix)),
                Set.of(s3Path(bucket, warehouseKeyPrefix))),
            Optional.empty(),
            context);

    AssumeRoleRequest capturedRequest = requestCaptor.getValue();
    // 5 tags are included when session tags enabled but trace_id not in context
    Assertions.assertThat(capturedRequest.tags()).hasSize(5);
    Assertions.assertThat(capturedRequest.tags())
        .anyMatch(tag -> tag.key().equals("polaris:catalog") && tag.value().equals("test-catalog"));
    Assertions.assertThat(capturedRequest.tags())
        .anyMatch(tag -> tag.key().equals("polaris:namespace") && tag.value().equals("db.schema"));
    Assertions.assertThat(capturedRequest.tags())
        .anyMatch(tag -> tag.key().equals("polaris:table") && tag.value().equals("my_table"));
    Assertions.assertThat(capturedRequest.tags())
        .anyMatch(
            tag -> tag.key().equals("polaris:principal") && tag.value().equals("test-principal"));
    // Roles are sorted alphabetically and joined with colon (comma is not allowed in STS tag
    // values)
    Assertions.assertThat(capturedRequest.tags())
        .anyMatch(tag -> tag.key().equals("polaris:roles") && tag.value().equals("admin:reader"));
    // Verify trace_id is NOT included when not present in context
    Assertions.assertThat(capturedRequest.tags())
        .noneMatch(tag -> tag.key().equals("polaris:trace_id"));

    // Verify transitive tag keys are set (without trace_id)
    Assertions.assertThat(capturedRequest.transitiveTagKeys())
        .containsExactlyInAnyOrder(
            "polaris:catalog",
            "polaris:namespace",
            "polaris:table",
            "polaris:principal",
            "polaris:roles");
  }

  @Test
  public void testSessionTagsWithTraceIdWhenBothFlagsEnabled() {
    StsClient stsClient = Mockito.mock(StsClient.class);
    String roleARN = "arn:aws:iam::012345678901:role/jdoe";
    String externalId = "externalId";
    String bucket = "bucket";
    String warehouseKeyPrefix = "path/to/warehouse";

    // Create a realm config with session tags AND trace_id enabled
    RealmConfig sessionTagsAndTraceIdEnabledConfig = SESSION_TAGS_WITH_TRACE_ID_CONFIG;

    ArgumentCaptor<AssumeRoleRequest> requestCaptor =
        ArgumentCaptor.forClass(AssumeRoleRequest.class);
    Mockito.when(stsClient.assumeRole(requestCaptor.capture())).thenReturn(ASSUME_ROLE_RESPONSE);

    // When INCLUDE_TRACE_ID_IN_SESSION_TAGS is enabled, StorageAccessConfigProvider populates
    // traceId in the context. The presence of traceId in the context determines whether it's
    // included in session tags (and in the cache key, since it's a normal field).
    CredentialVendingContext context =
        CredentialVendingContext.builder()
            .principalName(Optional.of("test-principal"))
            .catalogName(Optional.of("test-catalog"))
            .namespace(Optional.of("db.schema"))
            .tableName(Optional.of("my_table"))
            .activatedRoles(List.of("admin", "reader"))
            .traceId(Optional.of("abc123def456"))
            .build();

    AwsStorageConfigurationInfo config =
        AwsStorageConfigurationInfo.builder()
            .addAllowedLocation(s3Path(bucket, warehouseKeyPrefix))
            .roleARN(roleARN)
            .externalId(externalId)
            .build();
    new AwsCredentialsStorageIntegration(stsClient, config, sessionTagsAndTraceIdEnabledConfig)
        .getStorageAccessConfig(
            toGrants(
                Set.of(s3Path(bucket, warehouseKeyPrefix)),
                Set.of(s3Path(bucket, warehouseKeyPrefix)),
                Set.of(s3Path(bucket, warehouseKeyPrefix))),
            Optional.empty(),
            context);

    AssumeRoleRequest capturedRequest = requestCaptor.getValue();
    // All 6 tags are included when both session tags AND trace_id are enabled
    Assertions.assertThat(capturedRequest.tags()).hasSize(6);
    Assertions.assertThat(capturedRequest.tags())
        .anyMatch(tag -> tag.key().equals("polaris:catalog") && tag.value().equals("test-catalog"));
    Assertions.assertThat(capturedRequest.tags())
        .anyMatch(tag -> tag.key().equals("polaris:namespace") && tag.value().equals("db.schema"));
    Assertions.assertThat(capturedRequest.tags())
        .anyMatch(tag -> tag.key().equals("polaris:table") && tag.value().equals("my_table"));
    Assertions.assertThat(capturedRequest.tags())
        .anyMatch(
            tag -> tag.key().equals("polaris:principal") && tag.value().equals("test-principal"));
    Assertions.assertThat(capturedRequest.tags())
        .anyMatch(tag -> tag.key().equals("polaris:roles") && tag.value().equals("admin:reader"));
    // Verify trace_id IS included when INCLUDE_TRACE_ID_IN_SESSION_TAGS is true
    Assertions.assertThat(capturedRequest.tags())
        .anyMatch(
            tag -> tag.key().equals("polaris:trace_id") && tag.value().equals("abc123def456"));

    // Verify transitive tag keys include trace_id
    Assertions.assertThat(capturedRequest.transitiveTagKeys())
        .containsExactlyInAnyOrder(
            "polaris:catalog",
            "polaris:namespace",
            "polaris:table",
            "polaris:principal",
            "polaris:roles",
            "polaris:trace_id");
  }

  @Test
  public void testSessionTagsNotIncludedWhenFeatureDisabled() {
    StsClient stsClient = Mockito.mock(StsClient.class);
    String roleARN = "arn:aws:iam::012345678901:role/jdoe";
    String externalId = "externalId";
    String bucket = "bucket";
    String warehouseKeyPrefix = "path/to/warehouse";

    ArgumentCaptor<AssumeRoleRequest> requestCaptor =
        ArgumentCaptor.forClass(AssumeRoleRequest.class);
    Mockito.when(stsClient.assumeRole(requestCaptor.capture())).thenReturn(ASSUME_ROLE_RESPONSE);

    CredentialVendingContext context =
        CredentialVendingContext.builder()
            .principalName(Optional.of("test-principal"))
            .catalogName(Optional.of("test-catalog"))
            .namespace(Optional.of("db.schema"))
            .tableName(Optional.of("my_table"))
            .build();

    // Use EMPTY_REALM_CONFIG which has session tags disabled by default
    AwsStorageConfigurationInfo config =
        AwsStorageConfigurationInfo.builder()
            .addAllowedLocation(s3Path(bucket, warehouseKeyPrefix))
            .roleARN(roleARN)
            .externalId(externalId)
            .build();
    new AwsCredentialsStorageIntegration(stsClient, config, EMPTY_REALM_CONFIG)
        .getStorageAccessConfig(
            toGrants(
                Set.of(s3Path(bucket, warehouseKeyPrefix)),
                Set.of(s3Path(bucket, warehouseKeyPrefix)),
                Set.of(s3Path(bucket, warehouseKeyPrefix))),
            Optional.empty(),
            CredentialVendingContext.empty());

    AssumeRoleRequest capturedRequest = requestCaptor.getValue();
    // Tags should be empty when feature is disabled
    Assertions.assertThat(capturedRequest.tags()).isEmpty();
    Assertions.assertThat(capturedRequest.transitiveTagKeys()).isEmpty();
  }

  @Test
  public void testSessionTagsWithPartialContext() {
    StsClient stsClient = Mockito.mock(StsClient.class);
    String roleARN = "arn:aws:iam::012345678901:role/jdoe";
    String externalId = "externalId";
    String bucket = "bucket";
    String warehouseKeyPrefix = "path/to/warehouse";

    RealmConfig sessionTagsEnabledConfig = SESSION_TAGS_ENABLED_CONFIG;

    ArgumentCaptor<AssumeRoleRequest> requestCaptor =
        ArgumentCaptor.forClass(AssumeRoleRequest.class);
    Mockito.when(stsClient.assumeRole(requestCaptor.capture())).thenReturn(ASSUME_ROLE_RESPONSE);

    // Only provide catalog name, no namespace/table
    CredentialVendingContext context =
        CredentialVendingContext.builder()
            .principalName(Optional.of("test-principal"))
            .catalogName(Optional.of("test-catalog"))
            .build();

    AwsStorageConfigurationInfo config =
        AwsStorageConfigurationInfo.builder()
            .addAllowedLocation(s3Path(bucket, warehouseKeyPrefix))
            .roleARN(roleARN)
            .externalId(externalId)
            .build();
    new AwsCredentialsStorageIntegration(stsClient, config, SESSION_TAGS_ENABLED_CONFIG)
        .getStorageAccessConfig(
            toGrants(
                Set.of(s3Path(bucket, warehouseKeyPrefix)),
                Set.of(s3Path(bucket, warehouseKeyPrefix)),
                Set.of(s3Path(bucket, warehouseKeyPrefix))),
            Optional.empty(),
            context);

    AssumeRoleRequest capturedRequest = requestCaptor.getValue();
    // 5 tags are included when session tags enabled but trace_id disabled (default)
    Assertions.assertThat(capturedRequest.tags()).hasSize(5);
    Assertions.assertThat(capturedRequest.tags())
        .anyMatch(tag -> tag.key().equals("polaris:catalog") && tag.value().equals("test-catalog"));
    Assertions.assertThat(capturedRequest.tags())
        .anyMatch(
            tag -> tag.key().equals("polaris:principal") && tag.value().equals("test-principal"));
    // Absent values should be "unknown"
    Assertions.assertThat(capturedRequest.tags())
        .anyMatch(tag -> tag.key().equals("polaris:namespace") && tag.value().equals("unknown"));
    Assertions.assertThat(capturedRequest.tags())
        .anyMatch(tag -> tag.key().equals("polaris:table") && tag.value().equals("unknown"));
    Assertions.assertThat(capturedRequest.tags())
        .anyMatch(tag -> tag.key().equals("polaris:roles") && tag.value().equals("unknown"));
    // trace_id is NOT included when INCLUDE_TRACE_ID_IN_SESSION_TAGS is not set (defaults to false)
    Assertions.assertThat(capturedRequest.tags())
        .noneMatch(tag -> tag.key().equals("polaris:trace_id"));
  }

  @Test
  public void testSessionTagsWithLongValues() {
    StsClient stsClient = Mockito.mock(StsClient.class);
    String roleARN = "arn:aws:iam::012345678901:role/jdoe";
    String externalId = "externalId";
    String bucket = "bucket";
    String warehouseKeyPrefix = "path/to/warehouse";

    ArgumentCaptor<AssumeRoleRequest> requestCaptor =
        ArgumentCaptor.forClass(AssumeRoleRequest.class);
    Mockito.when(stsClient.assumeRole(requestCaptor.capture())).thenReturn(ASSUME_ROLE_RESPONSE);

    // Create context with very long namespace (over 256 chars)
    String longNamespace = "db." + "a".repeat(300) + ".schema";
    CredentialVendingContext context =
        CredentialVendingContext.builder()
            .principalName(Optional.of("test-principal"))
            .catalogName(Optional.of("test-catalog"))
            .namespace(Optional.of(longNamespace))
            .build();

    AwsStorageConfigurationInfo config =
        AwsStorageConfigurationInfo.builder()
            .addAllowedLocation(s3Path(bucket, warehouseKeyPrefix))
            .roleARN(roleARN)
            .externalId(externalId)
            .build();
    new AwsCredentialsStorageIntegration(stsClient, config, SESSION_TAGS_ENABLED_CONFIG)
        .getStorageAccessConfig(
            toGrants(
                Set.of(s3Path(bucket, warehouseKeyPrefix)),
                Set.of(s3Path(bucket, warehouseKeyPrefix)),
                Set.of(s3Path(bucket, warehouseKeyPrefix))),
            Optional.empty(),
            context);

    AssumeRoleRequest capturedRequest = requestCaptor.getValue();
    // Verify namespace tag is truncated to 256 characters
    Assertions.assertThat(capturedRequest.tags())
        .anyMatch(tag ->
            tag.key().equals("polaris:namespace")
                && tag.value().length() == 256
                && tag.value().startsWith("db."));
  }

  @Test
  public void testSessionTagsWithEmptyContext() {
    StsClient stsClient = Mockito.mock(StsClient.class);
    String roleARN = "arn:aws:iam::012345678901:role/jdoe";
    String externalId = "externalId";
    String bucket = "bucket";
    String warehouseKeyPrefix = "path/to/warehouse";

    ArgumentCaptor<AssumeRoleRequest> requestCaptor =
        ArgumentCaptor.forClass(AssumeRoleRequest.class);
    Mockito.when(stsClient.assumeRole(requestCaptor.capture())).thenReturn(ASSUME_ROLE_RESPONSE);

    // Use empty context
    AwsStorageConfigurationInfo config =
        AwsStorageConfigurationInfo.builder()
            .addAllowedLocation(s3Path(bucket, warehouseKeyPrefix))
            .roleARN(roleARN)
            .externalId(externalId)
            .build();
    new AwsCredentialsStorageIntegration(stsClient, config, SESSION_TAGS_ENABLED_CONFIG)
        .getStorageAccessConfig(
            toGrants(
                Set.of(s3Path(bucket, warehouseKeyPrefix)),
                Set.of(s3Path(bucket, warehouseKeyPrefix)),
                Set.of(s3Path(bucket, warehouseKeyPrefix))),
            Optional.empty(),
            CredentialVendingContext.empty());

    AssumeRoleRequest capturedRequest = requestCaptor.getValue();
    // Empty context means no tags are added
    Assertions.assertThat(capturedRequest.tags()).isEmpty();
    Assertions.assertThat(capturedRequest.transitiveTagKeys()).isEmpty();
  }

  /*
   * Helper method to invoke getSubscopedCreds and capture the AssumeRoleRequest for assertions.
   */
  private AssumeRoleRequest invokeGetSubscopedCredsAndCaptureRequest(
      RealmConfig realmConfig, CredentialVendingContext context) {
    StsClient stsClient = Mockito.mock(StsClient.class);
    String roleARN = "arn:aws:iam::012345678901:role/jdoe";
    String externalId = "externalId";
    String bucket = "bucket";
    String warehouseKeyPrefix = "path/to/warehouse";

    ArgumentCaptor<AssumeRoleRequest> requestCaptor =
        ArgumentCaptor.forClass(AssumeRoleRequest.class);
    Mockito.when(stsClient.assumeRole(requestCaptor.capture())).thenReturn(ASSUME_ROLE_RESPONSE);

    AwsStorageConfigurationInfo config =
        AwsStorageConfigurationInfo.builder()
            .addAllowedLocation(s3Path(bucket, warehouseKeyPrefix))
            .roleARN(roleARN)
            .externalId(externalId)
            .build();
    new AwsCredentialsStorageIntegration(stsClient, config, realmConfig)
        .getStorageAccessConfig(
            toGrants(
                Set.of(s3Path(bucket, warehouseKeyPrefix)),
                Set.of(s3Path(bucket, warehouseKeyPrefix)),
                Set.of(s3Path(bucket, warehouseKeyPrefix))),
            Optional.empty(),
            context);

    return requestCaptor.getValue();
  }

  @Test
  public void testRealmSessionTagIncludedWhenConfigured() {
    CredentialVendingContext context =
        CredentialVendingContext.builder()
            .principalName(Optional.of("test-principal"))
            .realm(Optional.of("my-realm"))
            .catalogName(Optional.of("test-catalog"))
            .namespace(Optional.of("db.schema"))
            .tableName(Optional.of("my_table"))
            .activatedRoles(List.of("admin"))
            .build();

    AssumeRoleRequest capturedRequest =
        invokeGetSubscopedCredsAndCaptureRequest(SESSION_TAGS_WITH_REALM_CONFIG, context);

    // 6 tags: realm + catalog + namespace + table + principal + roles
    Assertions.assertThat(capturedRequest.tags()).hasSize(6);
    Assertions.assertThat(capturedRequest.tags())
        .anyMatch(tag -> tag.key().equals("polaris:realm") && tag.value().equals("my-realm"));
    Assertions.assertThat(capturedRequest.tags())
        .anyMatch(tag -> tag.key().equals("polaris:catalog") && tag.value().equals("test-catalog"));
    Assertions.assertThat(capturedRequest.transitiveTagKeys()).contains("polaris:realm");
  }

  @Test
  public void testRealmSessionTagNotIncludedWhenNotConfigured() {
    CredentialVendingContext context =
        CredentialVendingContext.builder()
            .principalName(Optional.of("test-principal"))
            .realm(Optional.of("my-realm"))
            .catalogName(Optional.of("test-catalog"))
            .build();

    // SESSION_TAGS_ENABLED_CONFIG does NOT include "realm" in the field list
    AssumeRoleRequest capturedRequest =
        invokeGetSubscopedCredsAndCaptureRequest(SESSION_TAGS_ENABLED_CONFIG, context);

    Assertions.assertThat(capturedRequest.tags())
        .noneMatch(tag -> tag.key().equals("polaris:realm"));
  }

  @Test
  public void testSessionTagValuesOnlyUseCharactersAllowedBySts() {
    // A principal with more than one activated principal role
    CredentialVendingContext context =
        CredentialVendingContext.builder()
            .principalName(Optional.of("test-principal"))
            .catalogName(Optional.of("test-catalog"))
            .namespace(Optional.of("db.schema"))
            .tableName(Optional.of("my_table"))
            .activatedRoles(List.of("admin", "reader"))
            .build();

    AssumeRoleRequest capturedRequest =
        invokeGetSubscopedCredsAndCaptureRequest(SESSION_TAGS_ENABLED_CONFIG, context);

    // STS rejects AssumeRole when a tag value does not match this pattern (tagValueType)
    Assertions.assertThat(capturedRequest.tags())
        .hasSize(5)
        .allSatisfy(tag -> assertThat(tag.value()).matches("[\\p{L}\\p{Z}\\p{N}_.:/=+\\-@]*"));
    Assertions.assertThat(capturedRequest.tags())
        .anyMatch(tag -> tag.key().equals("polaris:roles") && tag.value().equals("admin:reader"));
  }

  @Test
  public void testSessionTagsAccessDeniedGracefulHandling() {
    StsClient stsClient = Mockito.mock(StsClient.class);
    String roleARN = "arn:aws:iam::012345678901:role/jdoe";
    String externalId = "externalId";
    String bucket = "bucket";
    String warehouseKeyPrefix = "path/to/warehouse";

    RealmConfig sessionTagsEnabledConfig =
        sessionTagFields("catalog", "namespace", "table", "principal", "roles");

    // Simulate STS throwing AccessDeniedException when sts:TagSession is not allowed
    // In AWS SDK v2, this is represented as StsException with error code "AccessDenied"
    StsException accessDeniedException =
        (StsException)
            StsException.builder()
                .message(
                    "User: arn:aws:iam::012345678901:user/test is not authorized to perform: "
                        + "sts:TagSession on resource: arn:aws:iam::012345678901:role/jdoe")
                .awsErrorDetails(
                    AwsErrorDetails.builder()
                        .errorCode("AccessDenied")
                        .errorMessage("Not authorized to perform sts:TagSession")
                        .serviceName("STS")
                        .build())
                .statusCode(403)
                .build();

    Mockito.when(stsClient.assumeRole(Mockito.any(AssumeRoleRequest.class)))
        .thenThrow(accessDeniedException);

    CredentialVendingContext context =
        CredentialVendingContext.builder()
            .principalName(Optional.of("test-principal"))
            .catalogName(Optional.of("test-catalog"))
            .namespace(Optional.of("test-namespace"))
            .tableName(Optional.of("test-table"))
            .build();

    AwsStorageConfigurationInfo config =
        AwsStorageConfigurationInfo.builder()
            .addAllowedLocation(s3Path(bucket, warehouseKeyPrefix))
            .roleARN(roleARN)
            .externalId(externalId)
            .build();

    // Verify that the StsException is thrown (not swallowed) when sts:TagSession is denied
    Assertions.assertThatThrownBy(() ->
            new AwsCredentialsStorageIntegration(stsClient, config, SESSION_TAGS_ENABLED_CONFIG)
                .getStorageAccessConfig(
                    toGrants(
                        Set.of(s3Path(bucket, warehouseKeyPrefix)),
                        Set.of(s3Path(bucket, warehouseKeyPrefix)),
                        Set.of(s3Path(bucket, warehouseKeyPrefix))),
                    Optional.empty(),
                    context))
        .isInstanceOf(software.amazon.awssdk.services.sts.model.StsException.class)
        .hasMessageContaining("sts:TagSession");
  }

  // Tests for the reuse of cached credentials by several principals

  private static final Map<String, Object> PRINCIPAL_INCLUDED =
      Map.of(INCLUDE_PRINCIPAL_NAME_IN_SUBSCOPED_CREDENTIAL.key(), "true");
  private static final Map<String, Object> PRINCIPAL_FIELD =
      Map.of(SESSION_NAME_FIELDS_IN_SUBSCOPED_CREDENTIAL.key(), List.of("principal"));
  private static final Map<String, Object> FOUR_FIELDS =
      Map.of(
          SESSION_NAME_FIELDS_IN_SUBSCOPED_CREDENTIAL.key(),
          List.of("realm", "catalog", "table", "principal"));
  private static final Map<String, Object> PRINCIPAL_TAG =
      Map.of(SESSION_TAGS_IN_SUBSCOPED_CREDENTIAL.key(), List.of("principal"));

  // A list with only a prefix has no fields, so the session name contains the principal
  private static final Map<String, Object> PRINCIPAL_INCLUDED_ONLY_PREFIX =
      Map.of(
          INCLUDE_PRINCIPAL_NAME_IN_SUBSCOPED_CREDENTIAL.key(),
          "true",
          SESSION_NAME_FIELDS_IN_SUBSCOPED_CREDENTIAL.key(),
          List.of("prefix-acme"));
  // The principal is in the session tags, but not in the session name
  private static final Map<String, Object> PRINCIPAL_TAG_OTHER_FIELDS =
      Map.of(
          SESSION_NAME_FIELDS_IN_SUBSCOPED_CREDENTIAL.key(),
          List.of("catalog", "table"),
          SESSION_TAGS_IN_SUBSCOPED_CREDENTIAL.key(),
          List.of("catalog", "principal"));

  static Stream<Map<String, Object>> settingsWithPrincipal() {
    return Stream.of(
        PRINCIPAL_INCLUDED,
        PRINCIPAL_INCLUDED_ONLY_PREFIX,
        PRINCIPAL_FIELD,
        FOUR_FIELDS,
        PRINCIPAL_TAG,
        PRINCIPAL_TAG_OTHER_FIELDS);
  }

  static Stream<Arguments> principalsWithTheSameSessionNameOrTags() {
    String prefix = "x".repeat(64);
    return Stream.of(
        // replaced characters
        Arguments.of(PRINCIPAL_INCLUDED, "team/etl", "team etl"),
        Arguments.of(PRINCIPAL_INCLUDED_ONLY_PREFIX, "team/etl", "team etl"),
        Arguments.of(PRINCIPAL_FIELD, "team/etl", "team etl"),
        Arguments.of(FOUR_FIELDS, "team/etl", "team etl"),
        Arguments.of(PRINCIPAL_TAG, "team*etl", "team#etl"),
        Arguments.of(PRINCIPAL_TAG_OTHER_FIELDS, "team*etl", "team#etl"),
        // truncated names
        Arguments.of(PRINCIPAL_INCLUDED, prefix + "1", prefix + "2"),
        Arguments.of(PRINCIPAL_FIELD, prefix + "1", prefix + "2"),
        Arguments.of(
            FOUR_FIELDS,
            "system:serviceaccount:data-platform:spark-writer",
            "system:serviceaccount:data-platform:spark-reader"),
        Arguments.of(PRINCIPAL_TAG, "x".repeat(256) + "1", "x".repeat(256) + "2"),
        // no principal name: the tag value is the placeholder "unknown"
        Arguments.of(PRINCIPAL_TAG, "unknown", null));
  }

  @ParameterizedTest
  @MethodSource("principalsWithTheSameSessionNameOrTags")
  public void testCredentialsAreNotSharedByPrincipalsWithTheSameSessionNameOrTags(
      Map<String, Object> settings, String principal, String otherPrincipal) {
    CachedVending vending = new CachedVending(settings);

    String keyId = vending.accessKeyId(principal);
    String otherKeyId = vending.accessKeyId(otherPrincipal);

    // Precondition: STS can't tell the two principals apart
    assertThat(vending.requests).first().isEqualTo(vending.request(otherPrincipal));
    assertThat(otherKeyId).isNotEqualTo(keyId);
  }

  @ParameterizedTest
  @MethodSource("settingsWithPrincipal")
  public void testCredentialsAreReusedForTheSamePrincipal(Map<String, Object> settings) {
    CachedVending vending = new CachedVending(settings);

    String aliceKeyId = vending.accessKeyId("alice");
    String bobKeyId = vending.accessKeyId("bob");

    assertThat(bobKeyId).isNotEqualTo(aliceKeyId);
    assertThat(vending.accessKeyId("alice")).isEqualTo(aliceKeyId);
    assertThat(vending.accessKeyId("bob")).isEqualTo(bobKeyId);
    assertThat(vending.requests).hasSize(2);
  }

  @ParameterizedTest
  @MethodSource("settingsWithPrincipal")
  public void testCredentialsAreReusedWithoutAPrincipalName(Map<String, Object> settings) {
    CachedVending vending = new CachedVending(settings);

    String keyId = vending.accessKeyId(null);

    assertThat(vending.accessKeyId(null)).isEqualTo(keyId);
    assertThat(vending.accessKeyId("alice")).isNotEqualTo(keyId);
    assertThat(vending.requests).hasSize(2);
  }

  static Stream<Map<String, Object>> settingsWithoutPrincipal() {
    return Stream.of(
        Map.of(),
        Map.of(SESSION_NAME_FIELDS_IN_SUBSCOPED_CREDENTIAL.key(), List.of("catalog", "table")),
        // The list of fields takes precedence, so the session name has no principal
        Map.of(
            INCLUDE_PRINCIPAL_NAME_IN_SUBSCOPED_CREDENTIAL.key(),
            "true",
            SESSION_NAME_FIELDS_IN_SUBSCOPED_CREDENTIAL.key(),
            List.of("catalog", "table")),
        Map.of(SESSION_TAGS_IN_SUBSCOPED_CREDENTIAL.key(), List.of("catalog", "table")));
  }

  @ParameterizedTest
  @MethodSource("settingsWithoutPrincipal")
  public void testCredentialsAreSharedWhenTheyDoNotContainThePrincipal(
      Map<String, Object> settings) {
    CachedVending vending = new CachedVending(settings);

    assertThat(vending.accessKeyId("bob")).isEqualTo(vending.accessKeyId("alice"));
    assertThat(vending.requests).hasSize(1);
  }

  /** Vends credentials for one table through a cache. STS returns a new key ID for each request. */
  private static class CachedVending {
    private final List<AssumeRoleRequest> requests = new ArrayList<>();
    private final AtomicInteger keyIds = new AtomicInteger();
    private final StorageCredentialCache cache = new StorageCredentialCache(() -> 100);
    private final RealmConfig realmConfig;

    CachedVending(Map<String, Object> settings) {
      this.realmConfig = new RealmConfigImpl((rc, name) -> settings.get(name), () -> "realm");
    }

    String accessKeyId(@Nullable String principalName) {
      return vend(cache, requests, principalName)
          .credentials()
          .get(StorageAccessProperty.AWS_KEY_ID.getPropertyName());
    }

    /** The request that STS gets for this principal when nothing is cached. */
    AssumeRoleRequest request(@Nullable String principalName) {
      List<AssumeRoleRequest> uncached = new ArrayList<>();
      vend(new StorageCredentialCache(() -> 100), uncached, principalName);
      return uncached.get(0);
    }

    private StorageAccessConfig vend(
        StorageCredentialCache usedCache,
        List<AssumeRoleRequest> sent,
        @Nullable String principalName) {
      StsClient stsClient = Mockito.mock(StsClient.class);
      Mockito.when(stsClient.assumeRole(Mockito.isA(AssumeRoleRequest.class)))
          .thenAnswer(invocation -> {
            sent.add(invocation.getArgument(0));
            return AssumeRoleResponse.builder()
                .credentials(
                    ASSUME_ROLE_RESPONSE.credentials().toBuilder()
                        .accessKeyId("key-" + keyIds.incrementAndGet())
                        .build())
                .build();
          });
      AwsStorageConfigurationInfo config =
          AwsStorageConfigurationInfo.builder()
              .addAllowedLocation("s3://bucket/warehouse")
              .roleARN("arn:aws:iam::012345678901:role/jdoe")
              .region("us-east-1")
              .build();
      Set<String> table = Set.of("s3://bucket/warehouse/ns/table");
      return new AwsCredentialsStorageIntegration(
              destination -> stsClient, c -> Optional.empty(), usedCache, config, realmConfig)
          .getStorageAccessConfig(
              toGrants(table, table, Set.of()),
              Optional.empty(),
              CredentialVendingContext.builder()
                  .realm(Optional.of("prod"))
                  .catalogName(Optional.of("analytics_catalog"))
                  .namespace(Optional.of("ns"))
                  .tableName(Optional.of("customer_events_daily"))
                  .principalName(Optional.ofNullable(principalName))
                  .build());
    }
  }

  // Tests for AwsStorageCredentialCacheKey equality

  private AwsStorageCredentialCacheKey awsKey(String roleSessionName, List<Tag> sessionTags) {
    return awsKey(roleSessionName, sessionTags, Optional.empty());
  }

  private AwsStorageCredentialCacheKey awsKey(
      String roleSessionName, List<Tag> sessionTags, Optional<String> principalName) {
    AwsStorageConfigurationInfo config =
        AwsStorageConfigurationInfo.builder()
            .addAllowedLocation("s3://bucket/path")
            .roleARN("arn:aws:iam::123456789012:role/test")
            .build();
    return AwsStorageCredentialCacheKey.of(
        "testRealm",
        config,
        Set.of("s3://bucket/path"),
        Set.of("s3://bucket/path"),
        Set.of("s3://bucket/path"),
        roleSessionName,
        sessionTags,
        principalName,
        Mockito.mock(StsClientProvider.class),
        cfg -> Optional.empty(),
        Mockito.mock(RealmConfig.class));
  }

  @Test
  public void testCacheKeyDifferentSessionNamesProduceDifferentKeys() {
    AwsStorageCredentialCacheKey key1 = awsKey("session-alice", List.of());
    AwsStorageCredentialCacheKey key2 = awsKey("session-bob", List.of());

    assertThat(key1).isNotEqualTo(key2);
  }

  @Test
  public void testCacheKeySameWhenInputsMatch() {
    AwsStorageCredentialCacheKey key1 = awsKey("test-session", List.of());
    AwsStorageCredentialCacheKey key2 = awsKey("test-session", List.of());

    assertThat(key1).isEqualTo(key2);
  }

  @Test
  public void testCacheKeyDifferentSessionTagsProduceDifferentKeys() {
    Tag tag1 = Tag.builder().key("catalog").value("c1").build();
    Tag tag2 = Tag.builder().key("catalog").value("c2").build();
    AwsStorageCredentialCacheKey key1 = awsKey("test-session", List.of(tag1));
    AwsStorageCredentialCacheKey key2 = awsKey("test-session", List.of(tag2));

    assertThat(key1).isNotEqualTo(key2);
  }

  @Test
  public void testCacheKeyDifferentPrincipalNamesProduceDifferentKeys() {
    AwsStorageCredentialCacheKey alice = awsKey("test-session", List.of(), Optional.of("alice"));
    AwsStorageCredentialCacheKey bob = awsKey("test-session", List.of(), Optional.of("bob"));
    AwsStorageCredentialCacheKey noPrincipal = awsKey("test-session", List.of(), Optional.empty());

    assertThat(alice).isNotEqualTo(bob).isNotEqualTo(noPrincipal);
    assertThat(alice)
        .isEqualTo(awsKey("test-session", List.of(), Optional.of("alice")))
        .hasSameHashCodeAs(awsKey("test-session", List.of(), Optional.of("alice")));
  }

  @Test
  public void testNoKmsForNonAwsReadOnly() {
    StsClient stsClient = Mockito.mock(StsClient.class);
    String roleARN = "arn:aws:iam::012345678901:role/jdoe";
    String externalId = "externalId";
    String bucket = "bucket";
    String warehouseKeyPrefix = "path/to/warehouse";

    // Test with no KMS keys and read-only for non-AWS (should not add any KMS statement)
    Mockito.when(stsClient.assumeRole(Mockito.isA(AssumeRoleRequest.class)))
        .thenAnswer(invocation -> {
          AssumeRoleRequest request = invocation.getArgument(0);
          IamPolicy policy = IamPolicy.fromJson(request.policy());

          // Verify no KMS statement exists
          assertThat(policy.statements())
              .noneMatch(stmt ->
                  stmt.actions().stream().anyMatch(action -> action.value().startsWith("kms:")));
          return ASSUME_ROLE_RESPONSE;
        });

    AwsStorageConfigurationInfo config =
        AwsStorageConfigurationInfo.builder()
            .addAllowedLocation(s3Path(bucket, warehouseKeyPrefix))
            .roleARN(roleARN)
            .externalId(externalId)
            .build();
    new AwsCredentialsStorageIntegration(stsClient, config, EMPTY_REALM_CONFIG)
        .getStorageAccessConfig(
            toGrants(
                Set.of(s3Path(bucket, warehouseKeyPrefix + "/table")),
                Set.of(s3Path(bucket, warehouseKeyPrefix + "/table")),
                Set.of()),
            Optional.empty(),
            CredentialVendingContext.empty());
  }
}
