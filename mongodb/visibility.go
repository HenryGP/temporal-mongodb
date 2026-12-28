package mongodb

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strings"
	"time"

	"github.com/temporalio/sqlparser"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/api/visibilityservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/visibility"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/persistence/visibility/store"
	"go.temporal.io/server/common/persistence/visibility/store/query"
	"go.temporal.io/server/common/resolver"
	"go.temporal.io/server/common/searchattribute"
	"go.temporal.io/server/common/searchattribute/sadefs"
)

const (
	visibilityCollectionName   = "workflow_visibility"
	visibilityPageTokenVersion = 1
	visibilityDatetimeFormat   = "2006-01-02T15:04:05.000000000Z07:00"
)

type visibilityStore struct {
	client                         *mongo.Client
	collection                     *mongo.Collection
	name                           string
	indexName                      string
	searchAttributesProvider       searchattribute.Provider
	searchAttributesMapperProvider searchattribute.MapperProvider
	namespaceRegistry              namespace.Registry
	chasmRegistry                  *chasm.Registry
	logger                         log.Logger
	metricsHandler                 metrics.Handler
}

type visibilityRecord struct {
	NamespaceID          string         `bson:"namespace_id"`
	WorkflowID           string         `bson:"workflow_id"`
	RunID                string         `bson:"run_id"`
	TypeName             string         `bson:"workflow_type_name"`
	StartTimeNanos       int64          `bson:"start_time"`
	ExecutionTimeNanos   int64          `bson:"execution_time"`
	CloseTimeNanos       *int64         `bson:"close_time,omitempty"`
	SortCloseTimeNanos   int64          `bson:"sort_close_time"`
	Status               int32          `bson:"status"`
	HistoryLength        *int64         `bson:"history_length,omitempty"`
	HistorySizeBytes     *int64         `bson:"history_size_bytes,omitempty"`
	ExecutionDuration    *int64         `bson:"execution_duration,omitempty"`
	StateTransitionCount *int64         `bson:"state_transition_count,omitempty"`
	Memo                 []byte         `bson:"memo,omitempty"`
	MemoEncoding         string         `bson:"memo_encoding,omitempty"`
	TaskQueue            string         `bson:"task_queue"`
	SearchAttributes     map[string]any `bson:"search_attributes,omitempty"`
	ParentWorkflowID     *string        `bson:"parent_workflow_id,omitempty"`
	ParentRunID          *string        `bson:"parent_run_id,omitempty"`
	RootWorkflowID       string         `bson:"root_workflow_id,omitempty"`
	RootRunID            string         `bson:"root_run_id,omitempty"`
	Version              int64          `bson:"version"`
}

type visibilityPageToken struct {
	Version        int       `json:"version"`
	SortCloseNanos int64     `json:"sort_close_nanos"`
	StartTimeNanos int64     `json:"start_time_nanos"`
	RunID          string    `json:"run_id"`
	QueryTime      time.Time `json:"query_time"`
}

var (
	_ visibility.VisibilityStoreFactory = (*Factory)(nil)
	_ store.VisibilityStore             = (*visibilityStore)(nil)
	_ store.AdminVisibilityStore        = (*visibilityStore)(nil)
)

func (f *Factory) NewVisibilityStore(
	cfg config.CustomDatastoreConfig,
	searchAttributesProvider searchattribute.Provider,
	searchAttributesMapperProvider searchattribute.MapperProvider,
	namespaceRegistry namespace.Registry,
	chasmRegistry *chasm.Registry,
	_ resolver.ServiceResolver,
	logger log.Logger,
	metricsHandler metrics.Handler,
) (store.VisibilityStore, error) {
	uri, databaseName, err := validateConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("invalid mongodb visibility configuration: %w", err)
	}
	if strings.TrimSpace(cfg.IndexName) == "" {
		return nil, errors.New("mongodb visibility indexName must not be empty")
	}
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		return nil, errors.New("unable to initialize mongodb visibility client; check the connection URI")
	}
	database := client.Database(databaseName)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := verifyVisibilitySchema(ctx, database); err != nil {
		_ = client.Disconnect(context.Background())
		return nil, fmt.Errorf("mongodb visibility schema is not ready: %w", err)
	}
	collectionOptions := options.Collection().SetReadConcern(readconcern.Majority()).SetReadPreference(readpref.Primary()).SetWriteConcern(writeconcern.Majority())
	return &visibilityStore{
		client:                         client,
		collection:                     database.Collection(visibilityCollectionName, collectionOptions),
		name:                           cfg.Name,
		indexName:                      cfg.IndexName,
		searchAttributesProvider:       searchAttributesProvider,
		searchAttributesMapperProvider: searchAttributesMapperProvider,
		namespaceRegistry:              namespaceRegistry,
		chasmRegistry:                  chasmRegistry,
		logger:                         logger,
		metricsHandler:                 metricsHandler,
	}, nil
}

func (s *visibilityStore) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = s.client.Disconnect(ctx)
}

func (s *visibilityStore) GetName() string      { return s.name }
func (s *visibilityStore) GetIndexName() string { return s.indexName }

func (s *visibilityStore) ValidateCustomSearchAttributes(values map[string]any) (map[string]any, error) {
	return values, nil
}

func (s *visibilityStore) RecordWorkflowExecutionStarted(ctx context.Context, request *store.InternalRecordWorkflowExecutionStartedRequest) error {
	record, err := s.recordFromRequest(request.InternalVisibilityRequestBase)
	if err != nil {
		return err
	}
	filter := bson.M{"namespace_id": record.NamespaceID, "run_id": record.RunID}
	_, err = s.collection.UpdateOne(ctx, filter, bson.M{"$setOnInsert": record}, options.UpdateOne().SetUpsert(true))
	if err != nil {
		return visibilityStoreError(metrics.VisibilityPersistenceRecordWorkflowExecutionStartedScope, err)
	}
	return nil
}

func (s *visibilityStore) RecordWorkflowExecutionClosed(ctx context.Context, request *store.InternalRecordWorkflowExecutionClosedRequest) error {
	record, err := s.recordFromRequest(request.InternalVisibilityRequestBase)
	if err != nil {
		return err
	}
	closeNanos := request.CloseTime.UnixNano()
	record.CloseTimeNanos = &closeNanos
	record.SortCloseTimeNanos = closeNanos
	record.HistoryLength = &request.HistoryLength
	record.HistorySizeBytes = &request.HistorySizeBytes
	durationNanos := request.ExecutionDuration.Nanoseconds()
	record.ExecutionDuration = &durationNanos
	record.StateTransitionCount = &request.StateTransitionCount
	return s.replaceVisibilityRecord(ctx, record, metrics.VisibilityPersistenceRecordWorkflowExecutionClosedScope)
}

func (s *visibilityStore) UpsertWorkflowExecution(ctx context.Context, request *store.InternalUpsertWorkflowExecutionRequest) error {
	record, err := s.recordFromRequest(request.InternalVisibilityRequestBase)
	if err != nil {
		return err
	}
	return s.replaceVisibilityRecord(ctx, record, metrics.VisibilityPersistenceUpsertWorkflowExecutionScope)
}

func (s *visibilityStore) replaceVisibilityRecord(ctx context.Context, record *visibilityRecord, operation string) error {
	filter := bson.M{"namespace_id": record.NamespaceID, "run_id": record.RunID, "version": bson.M{"$lt": record.Version}}
	result, err := s.collection.ReplaceOne(ctx, filter, record)
	if err != nil {
		return visibilityStoreError(operation, err)
	}
	if result.MatchedCount > 0 {
		return nil
	}
	_, err = s.collection.InsertOne(ctx, record)
	if mongo.IsDuplicateKeyError(err) {
		// A concurrent writer may have inserted this run after ReplaceOne found
		// no document. Retry the version-guarded replacement so a newer write is
		// not lost behind the unique namespace/run index.
		_, retryErr := s.collection.ReplaceOne(ctx, filter, record)
		if retryErr != nil {
			return visibilityStoreError(operation, retryErr)
		}
		return nil
	}
	if err != nil {
		return visibilityStoreError(operation, err)
	}
	return nil
}

func (s *visibilityStore) DeleteWorkflowExecution(ctx context.Context, request *manager.VisibilityDeleteWorkflowExecutionRequest) error {
	_, err := s.collection.DeleteOne(ctx, bson.M{"namespace_id": request.NamespaceID.String(), "run_id": request.RunID})
	if err != nil {
		return visibilityStoreError(metrics.VisibilityPersistenceDeleteWorkflowExecutionScope, err)
	}
	return nil
}

func (s *visibilityStore) ListWorkflowExecutions(ctx context.Context, request *manager.ListWorkflowExecutionsRequestV2) (*store.InternalListExecutionsResponse, error) {
	converter, typeMap, err := s.newQueryConverter(request.Namespace, nil, chasm.UnspecifiedArchetypeID)
	if err != nil {
		return nil, err
	}
	return s.listExecutions(ctx, request.NamespaceID, request.Query, request.PageSize, request.NextPageToken, converter, typeMap)
}

func (s *visibilityStore) ListChasmExecutions(ctx context.Context, request *visibilityservice.ListChasmExecutionsRequest) (*store.InternalListExecutionsResponse, error) {
	mapper, err := s.chasmMapper(request.GetArchetypeId())
	if err != nil {
		return nil, err
	}
	converter, typeMap, err := s.newQueryConverter(namespace.Name(request.GetNamespace()), mapper, request.GetArchetypeId())
	if err != nil {
		return nil, err
	}
	return s.listExecutions(ctx, namespace.ID(request.GetNamespaceId()), request.GetQuery(), int(request.GetPageSize()), request.GetNextPageToken(), converter, typeMap)
}

func (s *visibilityStore) listExecutions(ctx context.Context, namespaceID namespace.ID, queryString string, pageSize int, nextPageToken []byte, converter *query.QueryConverter[bson.M], typeMap searchattribute.NameTypeMap) (*store.InternalListExecutionsResponse, error) {
	if pageSize <= 0 {
		return nil, serviceerror.NewInvalidArgument("visibility page size must be greater than zero")
	}
	var token *visibilityPageToken
	queryTime := time.Now().UTC()
	if len(nextPageToken) > 0 {
		decoded, err := base64.RawURLEncoding.DecodeString(string(nextPageToken))
		if err != nil {
			return nil, serviceerror.NewInvalidArgument("invalid visibility next page token")
		}
		var parsed visibilityPageToken
		if err := json.Unmarshal(decoded, &parsed); err != nil || parsed.Version != visibilityPageTokenVersion || parsed.RunID == "" || parsed.QueryTime.IsZero() {
			return nil, serviceerror.NewInvalidArgument("invalid visibility next page token")
		}
		token = &parsed
		queryTime = token.QueryTime
	}
	converter.WithQueryTime(queryTime)
	filter, params, err := s.buildQuery(converter, namespaceID, queryString)
	if err != nil {
		return nil, err
	}
	if token == nil {
		token = &visibilityPageToken{Version: visibilityPageTokenVersion, QueryTime: queryTime}
	}
	if len(params.OrderBy) != 0 {
		return nil, serviceerror.NewInvalidArgument("ORDER BY clause is not supported")
	}
	if len(nextPageToken) > 0 {
		filter = andMongoFilters(filter, bson.M{"$or": bson.A{
			bson.M{"sort_close_time": bson.M{"$lt": token.SortCloseNanos}},
			bson.M{"sort_close_time": token.SortCloseNanos, "start_time": bson.M{"$lt": token.StartTimeNanos}},
			bson.M{"sort_close_time": token.SortCloseNanos, "start_time": token.StartTimeNanos, "run_id": bson.M{"$gt": token.RunID}},
		}})
	}
	cursor, err := s.collection.Find(ctx, filter, options.Find().SetSort(bson.D{{Key: "sort_close_time", Value: -1}, {Key: "start_time", Value: -1}, {Key: "run_id", Value: 1}}).SetLimit(int64(pageSize)))
	if err != nil {
		return nil, visibilityStoreError(metrics.VisibilityPersistenceListWorkflowExecutionsScope, err)
	}
	defer func() { _ = cursor.Close(ctx) }()
	var records []visibilityRecord
	if err := cursor.All(ctx, &records); err != nil {
		return nil, visibilityStoreError(metrics.VisibilityPersistenceListWorkflowExecutionsScope, err)
	}
	response := &store.InternalListExecutionsResponse{Executions: make([]*store.InternalExecutionInfo, 0, len(records))}
	for i := range records {
		info, err := s.recordToInfo(&records[i], typeMap)
		if err != nil {
			return nil, err
		}
		response.Executions = append(response.Executions, info)
	}
	if len(records) == pageSize {
		last := records[len(records)-1]
		token.SortCloseNanos = last.SortCloseTimeNanos
		token.StartTimeNanos = last.StartTimeNanos
		token.RunID = last.RunID
		encoded, err := json.Marshal(token)
		if err != nil {
			return nil, serviceerror.NewInternalf("encode visibility next page token: %v", err)
		}
		response.NextPageToken = []byte(base64.RawURLEncoding.EncodeToString(encoded))
	}
	return response, nil
}

func (s *visibilityStore) CountWorkflowExecutions(ctx context.Context, request *manager.CountWorkflowExecutionsRequest) (*store.InternalCountExecutionsResponse, error) {
	converter, typeMap, err := s.newQueryConverter(request.Namespace, nil, chasm.UnspecifiedArchetypeID)
	if err != nil {
		return nil, err
	}
	return s.countExecutions(ctx, request.NamespaceID, request.Query, converter, typeMap)
}

func (s *visibilityStore) CountChasmExecutions(ctx context.Context, request *visibilityservice.CountChasmExecutionsRequest) (*store.InternalCountExecutionsResponse, error) {
	mapper, err := s.chasmMapper(request.GetArchetypeId())
	if err != nil {
		return nil, err
	}
	converter, typeMap, err := s.newQueryConverter(namespace.Name(request.GetNamespace()), mapper, request.GetArchetypeId())
	if err != nil {
		return nil, err
	}
	return s.countExecutions(ctx, namespace.ID(request.GetNamespaceId()), request.GetQuery(), converter, typeMap)
}

func (s *visibilityStore) countExecutions(ctx context.Context, namespaceID namespace.ID, queryString string, converter *query.QueryConverter[bson.M], typeMap searchattribute.NameTypeMap) (*store.InternalCountExecutionsResponse, error) {
	filter, params, err := s.buildQuery(converter, namespaceID, queryString)
	if err != nil {
		return nil, err
	}
	if len(params.OrderBy) != 0 {
		return nil, serviceerror.NewInvalidArgument("ORDER BY clause is not supported")
	}
	if len(params.GroupBy) == 0 {
		count, err := s.collection.CountDocuments(ctx, filter)
		if err != nil {
			return nil, visibilityStoreError(metrics.VisibilityPersistenceCountWorkflowExecutionsScope, err)
		}
		return &store.InternalCountExecutionsResponse{Count: count}, nil
	}
	field := visibilityFieldPath(params.GroupBy[0])
	pipeline := mongo.Pipeline{
		bson.D{{Key: "$match", Value: filter}},
		bson.D{{Key: "$group", Value: bson.D{{Key: "_id", Value: "$" + field}, {Key: "count", Value: bson.D{{Key: "$sum", Value: 1}}}}}},
		bson.D{{Key: "$sort", Value: bson.D{{Key: "_id", Value: 1}}}},
	}
	cursor, err := s.collection.Aggregate(ctx, pipeline)
	if err != nil {
		return nil, visibilityStoreError(metrics.VisibilityPersistenceCountWorkflowExecutionsScope, err)
	}
	defer func() { _ = cursor.Close(ctx) }()
	response := &store.InternalCountExecutionsResponse{}
	for cursor.Next(ctx) {
		var row struct {
			Value any   `bson:"_id"`
			Count int64 `bson:"count"`
		}
		if err := cursor.Decode(&row); err != nil {
			return nil, visibilityStoreError(metrics.VisibilityPersistenceCountWorkflowExecutionsScope, err)
		}
		payload, err := sadefs.EncodeValue(row.Value, params.GroupBy[0].ValueType)
		if err != nil {
			return nil, serviceerror.NewInternalf("encode visibility aggregation value: %v", err)
		}
		response.Groups = append(response.Groups, store.InternalAggregationGroup{GroupValues: []*commonpb.Payload{payload}, Count: row.Count})
		response.Count += row.Count
	}
	if err := cursor.Err(); err != nil {
		return nil, visibilityStoreError(metrics.VisibilityPersistenceCountWorkflowExecutionsScope, err)
	}
	return response, nil
}

func (s *visibilityStore) GetWorkflowExecution(ctx context.Context, request *manager.GetWorkflowExecutionRequest) (*store.InternalGetWorkflowExecutionResponse, error) {
	var record visibilityRecord
	err := s.collection.FindOne(ctx, bson.M{"namespace_id": request.NamespaceID.String(), "run_id": request.RunID}).Decode(&record)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, serviceerror.NewNotFound("visibility execution not found")
	}
	if err != nil {
		return nil, visibilityStoreError(metrics.VisibilityPersistenceGetWorkflowExecutionScope, err)
	}
	typeMap, err := s.getSearchAttributesTypeMap()
	if err != nil {
		return nil, err
	}
	info, err := s.recordToInfo(&record, store.CombineTypeMaps(typeMap, nil))
	if err != nil {
		return nil, err
	}
	return &store.InternalGetWorkflowExecutionResponse{Execution: info}, nil
}

func (s *visibilityStore) AdminListExecutions(ctx context.Context, request *adminservice.ListExecutionsRequest) (*store.InternalListExecutionsResponse, error) {
	namespaceName := namespace.Name(request.GetNamespace())
	namespaceID := namespace.EmptyID
	var err error
	if namespaceName != namespace.EmptyName {
		namespaceID, err = s.namespaceRegistry.GetNamespaceID(namespaceName)
		if err != nil {
			return nil, err
		}
	}
	converter, typeMap, err := s.newQueryConverter(namespaceName, nil, chasm.UnspecifiedArchetypeID)
	if err != nil {
		return nil, err
	}
	converter.WithDisableDefaultNamespaceDivision()
	return s.listExecutions(ctx, namespaceID, request.GetQuery(), int(request.GetPageSize()), request.GetNextPageToken(), converter, typeMap)
}

func (s *visibilityStore) AdminCountExecutions(ctx context.Context, request *adminservice.CountExecutionsRequest) (*store.InternalCountExecutionsResponse, error) {
	namespaceName := namespace.Name(request.GetNamespace())
	namespaceID := namespace.EmptyID
	var err error
	if namespaceName != namespace.EmptyName {
		namespaceID, err = s.namespaceRegistry.GetNamespaceID(namespaceName)
		if err != nil {
			return nil, err
		}
	}
	converter, typeMap, err := s.newQueryConverter(namespaceName, nil, chasm.UnspecifiedArchetypeID)
	if err != nil {
		return nil, err
	}
	converter.WithDisableDefaultNamespaceDivision()
	return s.countExecutions(ctx, namespaceID, request.GetQuery(), converter, typeMap)
}

func (*visibilityStore) AddSearchAttributes(context.Context, *manager.AddSearchAttributesRequest) error {
	// The wildcard search-attribute index supports new attributes without a collection migration.
	return nil
}

func (s *visibilityStore) buildQuery(converter *query.QueryConverter[bson.M], namespaceID namespace.ID, queryString string) (bson.M, *query.QueryParams[bson.M], error) {
	params, err := converter.Convert(queryString)
	if err != nil {
		if converterErr, ok := errors.AsType[*query.ConverterError](err); ok {
			return nil, nil, converterErr.ToInvalidArgument()
		}
		return nil, nil, err
	}
	filter := params.QueryExpr
	if filter == nil {
		filter = bson.M{}
	}
	if namespaceID != namespace.EmptyID {
		filter = andMongoFilters(filter, bson.M{"namespace_id": namespaceID.String()})
	}
	return filter, params, nil
}

func (s *visibilityStore) newQueryConverter(namespaceName namespace.Name, chasmMapper *chasm.VisibilitySearchAttributesMapper, archetypeID chasm.ArchetypeID) (*query.QueryConverter[bson.M], searchattribute.NameTypeMap, error) {
	typeMap, err := s.getSearchAttributesTypeMap()
	if err != nil {
		return nil, searchattribute.NameTypeMap{}, err
	}
	var mapper searchattribute.Mapper
	if namespaceName != namespace.EmptyName {
		if s.searchAttributesMapperProvider != nil {
			mapper, err = s.searchAttributesMapperProvider.GetMapper(namespaceName)
			if err != nil {
				return nil, searchattribute.NameTypeMap{}, err
			}
		} else {
			mapper = &searchattribute.NoopMapper{}
		}
	}
	combinedTypeMap := store.CombineTypeMaps(typeMap, chasmMapper)
	converter := query.NewQueryConverter[bson.M](mongoVisibilityQueryConverter{}, namespaceName, combinedTypeMap, mapper, s.metricsHandler, s.logger).
		WithChasmMapper(chasmMapper).
		WithArchetypeID(archetypeID)
	return converter, combinedTypeMap, nil
}

func (s *visibilityStore) getSearchAttributesTypeMap() (searchattribute.NameTypeMap, error) {
	typeMap, err := s.searchAttributesProvider.GetSearchAttributes(s.indexName, false)
	if err != nil {
		return searchattribute.NameTypeMap{}, serviceerror.NewUnavailablef("unable to read search attribute types: %v", err)
	}
	return typeMap, nil
}

func (s *visibilityStore) chasmMapper(archetypeID chasm.ArchetypeID) (*chasm.VisibilitySearchAttributesMapper, error) {
	if s.chasmRegistry == nil {
		return nil, serviceerror.NewInvalidArgument("CHASM visibility is not configured")
	}
	component, ok := s.chasmRegistry.ComponentByID(archetypeID)
	if !ok {
		return nil, serviceerror.NewInvalidArgumentf("unknown archetype ID: %d", archetypeID)
	}
	return component.SearchAttributesMapper(), nil
}

func (s *visibilityStore) recordFromRequest(request *store.InternalVisibilityRequestBase) (*visibilityRecord, error) {
	if request == nil {
		return nil, serviceerror.NewInvalidArgument("visibility request is required")
	}
	searchAttributes, err := s.decodeSearchAttributes(request.SearchAttributes)
	if err != nil {
		return nil, err
	}
	sortCloseTime := int64(math.MaxInt64)
	return &visibilityRecord{
		NamespaceID:        request.NamespaceID,
		WorkflowID:         request.WorkflowID,
		RunID:              request.RunID,
		TypeName:           request.WorkflowTypeName,
		StartTimeNanos:     request.StartTime.UnixNano(),
		ExecutionTimeNanos: request.ExecutionTime.UnixNano(),
		SortCloseTimeNanos: sortCloseTime,
		Status:             int32(request.Status),
		Memo:               request.Memo.GetData(),
		MemoEncoding:       request.Memo.GetEncodingType().String(),
		TaskQueue:          request.TaskQueue,
		SearchAttributes:   searchAttributes,
		ParentWorkflowID:   request.ParentWorkflowID,
		ParentRunID:        request.ParentRunID,
		RootWorkflowID:     request.RootWorkflowID,
		RootRunID:          request.RootRunID,
		Version:            request.TaskID,
	}, nil
}

func (s *visibilityStore) decodeSearchAttributes(attributes *commonpb.SearchAttributes) (map[string]any, error) {
	if len(attributes.GetIndexedFields()) == 0 {
		return nil, nil
	}
	typeMap, err := s.getSearchAttributesTypeMap()
	if err != nil {
		return nil, err
	}
	values, err := searchattribute.Decode(attributes, &typeMap, false)
	if err != nil {
		if _, ok := errors.AsType[*serviceerror.InvalidArgument](err); !ok {
			return nil, err
		}
	}
	for name, value := range values {
		if value == nil {
			delete(values, name)
			continue
		}
		if date, ok := value.(time.Time); ok {
			values[name] = date.UnixNano()
		}
	}
	return values, nil
}

func (s *visibilityStore) recordToInfo(record *visibilityRecord, typeMap searchattribute.NameTypeMap) (*store.InternalExecutionInfo, error) {
	info := &store.InternalExecutionInfo{
		NamespaceID:          record.NamespaceID,
		WorkflowID:           record.WorkflowID,
		RunID:                record.RunID,
		TypeName:             record.TypeName,
		StartTime:            time.Unix(0, record.StartTimeNanos).UTC(),
		ExecutionTime:        time.Unix(0, record.ExecutionTimeNanos).UTC(),
		Status:               enumspb.WorkflowExecutionStatus(record.Status),
		HistoryLength:        int64Value(record.HistoryLength),
		HistorySizeBytes:     int64Value(record.HistorySizeBytes),
		StateTransitionCount: int64Value(record.StateTransitionCount),
		TaskQueue:            record.TaskQueue,
		Memo:                 persistence.NewDataBlob(record.Memo, record.MemoEncoding),
		RootWorkflowID:       record.RootWorkflowID,
		RootRunID:            record.RootRunID,
	}
	if record.CloseTimeNanos != nil {
		info.CloseTime = time.Unix(0, *record.CloseTimeNanos).UTC()
	}
	if record.ExecutionDuration != nil {
		info.ExecutionDuration = time.Duration(*record.ExecutionDuration)
	}
	if record.ParentWorkflowID != nil {
		info.ParentWorkflowID = *record.ParentWorkflowID
	}
	if record.ParentRunID != nil {
		info.ParentRunID = *record.ParentRunID
	}
	if len(record.SearchAttributes) > 0 {
		values := make(map[string]any, len(record.SearchAttributes))
		for name, value := range record.SearchAttributes {
			if nanos, ok := value.(int64); ok {
				if attributeType, err := typeMap.GetType(name); err == nil && attributeType == enumspb.INDEXED_VALUE_TYPE_DATETIME {
					values[name] = time.Unix(0, nanos).UTC()
					continue
				}
			}
			values[name] = value
		}
		encoded, err := searchattribute.Encode(values, &typeMap)
		if err != nil {
			return nil, serviceerror.NewInternalf("encode visibility search attributes: %v", err)
		}
		info.SearchAttributes = encoded
	}
	return info, nil
}

func int64Value(value *int64) int64 {
	if value == nil {
		return 0
	}
	return *value
}

func visibilityStoreError(operation string, err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("%s operation failed: %w", operation, err)
	}
	return serviceerror.NewUnavailablef("%s operation failed: %v", operation, err)
}

func andMongoFilters(left, right bson.M) bson.M {
	if len(left) == 0 {
		return right
	}
	if len(right) == 0 {
		return left
	}
	return bson.M{"$and": bson.A{left, right}}
}

func visibilityFieldPath(column *query.SAColumn) string {
	if sadefs.IsSystem(column.FieldName) {
		return sadefs.GetSqlDbColName(column.FieldName)
	}
	return "search_attributes." + column.FieldName
}

type mongoVisibilityQueryConverter struct{}

var _ query.StoreQueryConverter[bson.M] = mongoVisibilityQueryConverter{}

func (mongoVisibilityQueryConverter) GetDatetimeFormat() string { return visibilityDatetimeFormat }

func (mongoVisibilityQueryConverter) BuildParenExpr(expr bson.M) (bson.M, error) { return expr, nil }

func (mongoVisibilityQueryConverter) BuildNotExpr(expr bson.M) (bson.M, error) {
	return bson.M{"$nor": bson.A{expr}}, nil
}

func (mongoVisibilityQueryConverter) BuildAndExpr(exprs ...bson.M) (bson.M, error) {
	return combineMongoExpressions("$and", exprs), nil
}

func (mongoVisibilityQueryConverter) BuildOrExpr(exprs ...bson.M) (bson.M, error) {
	return combineMongoExpressions("$or", exprs), nil
}

func combineMongoExpressions(operator string, expressions []bson.M) bson.M {
	filtered := make(bson.A, 0, len(expressions))
	for _, expression := range expressions {
		if len(expression) != 0 {
			filtered = append(filtered, expression)
		}
	}
	if len(filtered) == 0 {
		return bson.M{}
	}
	if len(filtered) == 1 {
		return filtered[0].(bson.M)
	}
	return bson.M{operator: filtered}
}

func (mongoVisibilityQueryConverter) ConvertComparisonExpr(operator string, column *query.SAColumn, value any) (bson.M, error) {
	value, err := mongoSearchAttributeValue(column, value)
	if err != nil {
		return nil, err
	}
	field := visibilityFieldPath(column)
	switch operator {
	case sqlparser.EqualStr:
		return bson.M{field: value}, nil
	case sqlparser.NotEqualStr:
		return bson.M{field: bson.M{"$ne": value}}, nil
	case sqlparser.LessThanStr:
		return bson.M{field: bson.M{"$lt": value}}, nil
	case sqlparser.GreaterThanStr:
		return bson.M{field: bson.M{"$gt": value}}, nil
	case sqlparser.LessEqualStr:
		return bson.M{field: bson.M{"$lte": value}}, nil
	case sqlparser.GreaterEqualStr:
		return bson.M{field: bson.M{"$gte": value}}, nil
	case sqlparser.InStr:
		return bson.M{field: bson.M{"$in": value}}, nil
	case sqlparser.NotInStr:
		return bson.M{field: bson.M{"$nin": value}}, nil
	default:
		return nil, query.NewConverterError("%s: operator %q is not supported", query.NotSupportedErrMessage, operator)
	}
}

func (mongoVisibilityQueryConverter) ConvertKeywordComparisonExpr(operator string, column *query.SAColumn, value any) (bson.M, error) {
	if operator != sqlparser.StartsWithStr && operator != sqlparser.NotStartsWithStr {
		return (mongoVisibilityQueryConverter{}).ConvertComparisonExpr(operator, column, value)
	}
	text, ok := value.(string)
	if !ok {
		return nil, query.NewConverterError("%s: keyword prefix requires a string", query.InvalidExpressionErrMessage)
	}
	condition := bson.M{"$regex": "^" + regexp.QuoteMeta(text)}
	if operator == sqlparser.NotStartsWithStr {
		condition = bson.M{"$not": condition}
	}
	return bson.M{visibilityFieldPath(column): condition}, nil
}

func (mongoVisibilityQueryConverter) ConvertKeywordListComparisonExpr(operator string, column *query.SAColumn, value any) (bson.M, error) {
	return (mongoVisibilityQueryConverter{}).ConvertComparisonExpr(operator, column, value)
}

func (mongoVisibilityQueryConverter) ConvertTextComparisonExpr(operator string, column *query.SAColumn, value any) (bson.M, error) {
	if operator != sqlparser.EqualStr && operator != sqlparser.NotEqualStr {
		return nil, query.NewOperatorNotSupportedError(column.Alias, column.ValueType, operator)
	}
	text, ok := value.(string)
	if !ok {
		return nil, query.NewConverterError("%s: text comparison requires a string", query.InvalidExpressionErrMessage)
	}
	tokens := make([]string, 0)
	for _, phrase := range query.TokenizeTextQueryString(text) {
		tokens = append(tokens, textTermPattern.FindAllString(phrase, -1)...)
	}
	if len(tokens) == 0 {
		return nil, query.NewConverterError("%s: text query contains no tokens", query.InvalidExpressionErrMessage)
	}
	field := visibilityFieldPath(column)
	terms := make(bson.A, 0, len(tokens))
	for _, token := range tokens {
		pattern := `(?:^|[^\p{L}\p{N}_])` + regexp.QuoteMeta(token) + `(?:$|[^\p{L}\p{N}_])`
		terms = append(terms, bson.M{field: bson.M{"$regex": pattern, "$options": "i"}})
	}
	if operator == sqlparser.NotEqualStr {
		return bson.M{"$nor": terms}, nil
	}
	return bson.M{"$or": terms}, nil
}

var textTermPattern = regexp.MustCompile(`[\p{L}\p{N}_]+`)

func (mongoVisibilityQueryConverter) ConvertRangeExpr(operator string, column *query.SAColumn, from, to any) (bson.M, error) {
	from, err := mongoSearchAttributeValue(column, from)
	if err != nil {
		return nil, err
	}
	toValue, err := mongoSearchAttributeValue(column, to)
	if err != nil {
		return nil, err
	}
	condition := bson.M{"$gte": from, "$lte": toValue}
	if operator == sqlparser.NotBetweenStr {
		return bson.M{"$nor": bson.A{bson.M{visibilityFieldPath(column): condition}}}, nil
	}
	return bson.M{visibilityFieldPath(column): condition}, nil
}

func (mongoVisibilityQueryConverter) ConvertIsExpr(operator string, column *query.SAColumn) (bson.M, error) {
	field := visibilityFieldPath(column)
	if operator == sqlparser.IsNullStr {
		return bson.M{field: nil}, nil
	}
	if operator == sqlparser.IsNotNullStr {
		return bson.M{field: bson.M{"$ne": nil}}, nil
	}
	return nil, query.NewConverterError("%s: operator %q is not supported", query.NotSupportedErrMessage, operator)
}

func mongoSearchAttributeValue(column *query.SAColumn, value any) (any, error) {
	switch v := value.(type) {
	case []any:
		converted := make(bson.A, len(v))
		for i := range v {
			item, err := mongoSearchAttributeValue(column, v[i])
			if err != nil {
				return nil, err
			}
			converted[i] = item
		}
		return converted, nil
	case string:
		if column.ValueType == enumspb.INDEXED_VALUE_TYPE_DATETIME {
			date, err := time.Parse(visibilityDatetimeFormat, v)
			if err != nil {
				date, err = time.Parse(time.RFC3339Nano, v)
			}
			if err != nil {
				return nil, query.NewConverterError("%s: invalid datetime %q", query.InvalidExpressionErrMessage, v)
			}
			return date.UnixNano(), nil
		}
		if column.FieldName == sadefs.ExecutionStatus {
			status, _ := enumspb.WorkflowExecutionStatusFromString(v)
			return int32(status), nil
		}
		return v, nil
	default:
		return value, nil
	}
}
