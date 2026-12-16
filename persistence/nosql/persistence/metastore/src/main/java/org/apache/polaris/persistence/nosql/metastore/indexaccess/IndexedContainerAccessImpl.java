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

package org.apache.polaris.persistence.nosql.metastore.indexaccess;

import static com.google.common.base.Preconditions.checkState;
import static org.apache.polaris.persistence.nosql.api.index.IndexKey.INDEX_KEY_SERIALIZER;
import static org.apache.polaris.persistence.nosql.api.obj.ObjRef.OBJ_REF_SERIALIZER;
import static org.apache.polaris.persistence.nosql.metastore.ContentIdentifier.indexKeyToIdentifier;
import static org.apache.polaris.persistence.nosql.metastore.ContentIdentifier.indexKeyToIdentifierBuilder;

import com.google.common.base.Suppliers;
import java.util.Optional;
import java.util.function.Supplier;
import org.apache.polaris.persistence.nosql.api.Persistence;
import org.apache.polaris.persistence.nosql.api.index.Index;
import org.apache.polaris.persistence.nosql.api.index.IndexKey;
import org.apache.polaris.persistence.nosql.api.obj.ObjRef;
import org.apache.polaris.persistence.nosql.coretypes.ContainerObj;
import org.apache.polaris.persistence.nosql.coretypes.ObjBase;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

final class IndexedContainerAccessImpl<C extends ContainerObj> extends IndexedContainerAccess<C> {
  private static final Logger LOGGER = LoggerFactory.getLogger(IndexedContainerAccessImpl.class);

  private final ObjRef containerObjRef;
  private final String referenceName;
  private final Class<C> referenceObjType;
  private final long catalogStableId;
  private Optional<C> refObj;
  private final Supplier<Optional<Index<ObjRef>>> nameIndexSupplier =
      Suppliers.memoize(this::supplyNameIndex);
  private final Supplier<Optional<Index<IndexKey>>> idIndexSupplier =
      Suppliers.memoize(this::supplyIdIndex);
  private final Persistence persistence;

  IndexedContainerAccessImpl(
      Persistence persistence,
      String referenceName,
      Class<C> referenceObjType,
      long catalogStableId) {
    this.persistence = persistence;
    this.referenceName = referenceName;
    this.referenceObjType = referenceObjType;
    this.catalogStableId = catalogStableId;
    this.containerObjRef = null;
  }

  IndexedContainerAccessImpl(
      Persistence persistence, Class<C> containerObjClass, ObjRef containerObjId) {
    this.persistence = persistence;
    this.referenceName = null;
    this.referenceObjType = containerObjClass;
    this.containerObjRef = containerObjId;
    this.catalogStableId = -1;
  }

  @SuppressWarnings("OptionalAssignedToNull")
  @Override
  public Optional<C> refObj() {
    if (this.refObj == null) {
      if (referenceName != null) {
        this.refObj = fetchCurrentReferenceHead(persistence, referenceName, referenceObjType);
        LOGGER.debug("Fetched head {} for reference '{}'", refObj, referenceName);
      } else if (containerObjRef != null) {
        this.refObj = Optional.ofNullable(persistence.fetch(containerObjRef, referenceObjType));
      } else {
        // Should really never ever happen
        throw new IllegalStateException();
      }
    }
    return this.refObj;
  }

  @Override
  public Optional<ObjBase> byId(long stableId) {
    return nameKeyById(stableId).flatMap(this::objByNameKey);
  }

  @Override
  public Optional<IndexKey> nameKeyById(long stableId) {
    return stableIdIndex()
        .flatMap(idIndex -> {
          var nameKey = idIndex.get(IndexKey.key(stableId));
          return Optional.ofNullable(nameKey);
        });
  }

  @Override
  public Optional<ObjBase> byParentIdAndName(long parentId, String name) {
    return (parentId != 0L
            ? nameKeyById(parentId)
                .map(parentKey ->
                    indexKeyToIdentifierBuilder(parentKey).addElements(name).build().toIndexKey())
            : Optional.of(IndexKey.key(name)))
        .flatMap(this::objByNameKey);
  }

  @Override
  public Optional<ObjBase> byNameOnRoot(String name) {
    return objByNameKey(IndexKey.key(name));
  }

  @Override
  public Optional<Index<ObjRef>> nameIndex() {
    return nameIndexSupplier.get();
  }

  @Override
  public Optional<Index<IndexKey>> stableIdIndex() {
    return idIndexSupplier.get();
  }

  @Override
  public long catalogStableId() {
    return catalogStableId;
  }

  @Override
  public Optional<ObjRef> objRefById(long stableId) {
    return nameKeyById(stableId).flatMap(this::objRefByName);
  }

  private Optional<ObjBase> objByNameKey(IndexKey nameKey) {
    return objRefByName(nameKey)
        .map(objRef -> {
          var obj = persistence.fetch(objRef, ObjBase.class);
          if (obj == null) {
            checkMissingEntityObject(nameKey, objRef);
          }
          return obj;
        });
  }

  /**
   * Called when the object referenced by an index entry of this snapshot does not exist.
   *
   * <p>If the current head of the reference still references the missing object, the persisted
   * metadata is inconsistent and an {@link IllegalStateException} is thrown. Otherwise, this
   * snapshot is stale: the entry has been changed or removed since, and the object it referenced
   * may have been purged by maintenance, so the entry is treated as absent.
   */
  private void checkMissingEntityObject(IndexKey nameKey, ObjRef objRef) {
    if (referenceName == null) {
      // Access to a specific container object, nothing to check against.
      return;
    }
    var currentObjRef =
        fetchCurrentReferenceHead(persistence, referenceName, referenceObjType)
            .map(head ->
                head.nameToObjRef().indexForRead(persistence, OBJ_REF_SERIALIZER).get(nameKey))
            .orElse(null);
    checkState(
        !objRef.equals(currentObjRef),
        "Inconsistent metastore in realm '%s': the entry '%s' of reference '%s' references the object %s, which does not exist",
        persistence.realmId(),
        String.join(".", indexKeyToIdentifier(nameKey).elements()),
        referenceName,
        objRef);
  }

  private Optional<ObjRef> objRefByName(IndexKey nameKey) {
    return nameIndex().flatMap(nameIdx -> Optional.ofNullable(nameIdx.get(nameKey)));
  }

  private Optional<Index<ObjRef>> supplyNameIndex() {
    return refObj().map(ref -> ref.nameToObjRef().indexForRead(persistence, OBJ_REF_SERIALIZER));
  }

  private Optional<Index<IndexKey>> supplyIdIndex() {
    return refObj()
        .map(ref -> ref.stableIdToName().indexForRead(persistence, INDEX_KEY_SERIALIZER));
  }
}
