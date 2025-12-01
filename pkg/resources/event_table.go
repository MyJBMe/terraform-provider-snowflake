package resources

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"

	"github.com/Snowflake-Labs/terraform-provider-snowflake/pkg/provider/resources"

	"github.com/Snowflake-Labs/terraform-provider-snowflake/pkg/internal/provider"
	"github.com/Snowflake-Labs/terraform-provider-snowflake/pkg/schemas"

	"github.com/Snowflake-Labs/terraform-provider-snowflake/pkg/helpers"
	"github.com/Snowflake-Labs/terraform-provider-snowflake/pkg/sdk"
	"github.com/hashicorp/terraform-plugin-sdk/v2/diag"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/customdiff"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/validation"
)

var eventTableSchema = map[string]*schema.Schema{
	"name": {
		Type:             schema.TypeString,
		Required:         true,
		Description:      blocklistedCharactersFieldDescription("Specifies the identifier for the event table; must be unique for the schema in which the event table is created."),
		DiffSuppressFunc: suppressIdentifierQuoting,
	},
	"database": {
		Type:             schema.TypeString,
		Required:         true,
		Description:      blocklistedCharactersFieldDescription("The database in which to create the event table."),
		ForceNew:         true,
		DiffSuppressFunc: suppressIdentifierQuoting,
	},
	"schema": {
		Type:             schema.TypeString,
		Required:         true,
		Description:      blocklistedCharactersFieldDescription("The schema in which to create the event table."),
		ForceNew:         true,
		DiffSuppressFunc: suppressIdentifierQuoting,
	},
	"copy_grants": {
		Type:             schema.TypeBool,
		Optional:         true,
		Default:          false,
		Description:      copyGrantsDescription("Retains the access permissions from the original event table when a event table is recreated using the OR REPLACE clause."),
		DiffSuppressFunc: IgnoreAfterCreation,
	},
	"change_tracking": {
		Type:             schema.TypeString,
		Optional:         true,
		Default:          BooleanDefault,
		ValidateDiagFunc: validateBooleanString,
		DiffSuppressFunc: IgnoreChangeToCurrentSnowflakeValueInShowWithMapping("change_tracking", func(x any) any {
			return x.(string) == "ON"
		}),
		Description: booleanStringFieldDescription("Specifies to enable or disable change tracking on the table."),
	},
	"data_retention_time_in_days": {
		Type:         schema.TypeInt,
		Optional:     true,
		Default:      IntDefault,
		Description:  "Specifies the retention period for the table so that Time Travel actions (SELECT, CLONE, UNDROP) can be performed on historical data in the table. If you wish to inherit the parent schema setting then pass in the schema attribute to this argument or do not fill this parameter at all; the default value for this field is -1, which is a fallback to use Snowflake default - in this case the schema value",
		ValidateFunc: validation.IntBetween(-1, 90),
	},
	"max_data_extension_time_in_days": {
		Type:         schema.TypeInt,
		Optional:     true,
		Default:      IntDefault,
		Description:  "Specifies the maximum number of days for which Snowflake can extend the data retention period for the table to prevent streams on the table from becoming stale. If you do not fill this parameter the default value for this field is -1, which is a fallback to use Snowflake default",
		ValidateFunc: validation.IntBetween(-1, 90),
	},
	"data_metric_function": {
		Type:     schema.TypeSet,
		Optional: true,
		Elem: &schema.Resource{
			Schema: map[string]*schema.Schema{
				"function_name": {
					Type:             schema.TypeString,
					Required:         true,
					Description:      "Identifier of the data metric function to add to the table or event table or drop from the table or event table. This function identifier must be provided without arguments in parenthesis.",
					DiffSuppressFunc: suppressIdentifierQuoting,
					ValidateDiagFunc: IsValidIdentifier[sdk.SchemaObjectIdentifier](),
				},
				"on": {
					Type:     schema.TypeSet,
					Required: true,
					Elem: &schema.Schema{
						Type: schema.TypeString,
					},
					Description: "The table or event table columns on which to associate the data metric function. The data types of the columns must match the data types of the columns specified in the data metric function definition.",
				},
				"schedule_status": {
					Type:             schema.TypeString,
					Required:         true,
					ValidateDiagFunc: sdkValidation(sdk.ToAllowedDataMetricScheduleStatusOption),
					Description:      fmt.Sprintf("The status of the metrics association. Valid values are: %v. When status of a data metric function is changed, it is being reassigned with `DROP DATA METRIC FUNCTION` and `ADD DATA METRIC FUNCTION`, and then its status is changed by `MODIFY DATA METRIC FUNCTION` ", possibleValuesListed(sdk.AllAllowedDataMetricScheduleStatusOptions)),
					DiffSuppressFunc: SuppressIfAny(NormalizeAndCompare(sdk.ToAllowedDataMetricScheduleStatusOption)),
				},
			},
		},
		Description:  "Data metric functions used for the event table.",
		RequiredWith: []string{"data_metric_schedule"},
	},
	"data_metric_schedule": {
		Type:     schema.TypeList,
		Optional: true,
		MaxItems: 1,
		Elem: &schema.Resource{
			Schema: map[string]*schema.Schema{
				"minutes": {
					Type:             schema.TypeInt,
					Optional:         true,
					Description:      fmt.Sprintf("Specifies an interval (in minutes) of wait time inserted between runs of the data metric function. Conflicts with `using_cron`. Valid values are: %s. Due to Snowflake limitations, changes in this field are not managed by the provider. Please consider using [taint](https://developer.hashicorp.com/terraform/cli/commands/taint) command, `using_cron` field, or [replace_triggered_by](https://developer.hashicorp.com/terraform/language/meta-arguments/lifecycle#replace_triggered_by) metadata argument.", possibleValuesListed(sdk.AllEventTableDataMetricScheduleMinutes)),
					ValidateDiagFunc: IntInSlice(sdk.AllEventTableDataMetricScheduleMinutes),
					ConflictsWith:    []string{"data_metric_schedule.0.using_cron"},
				},
				"using_cron": {
					Type:          schema.TypeString,
					Optional:      true,
					Description:   "Specifies a cron expression and time zone for periodically running the data metric function. Supports a subset of standard cron utility syntax. Conflicts with `minutes`.",
					ConflictsWith: []string{"data_metric_schedule.0.minutes"},
				},
			},
		},
		Description:  "Specifies the schedule to run the data metric functions periodically.",
		RequiredWith: []string{"data_metric_function"},
	},
	"comment": {
		Type:        schema.TypeString,
		Optional:    true,
		Description: "Specifies a comment for the event table.",
	},
	"row_access_policy": {
		Type:     schema.TypeList,
		MaxItems: 1,
		Optional: true,
		Elem: &schema.Resource{
			Schema: map[string]*schema.Schema{
				"policy_name": {
					Type:             schema.TypeString,
					Required:         true,
					DiffSuppressFunc: suppressIdentifierQuoting,
					ValidateDiagFunc: IsValidIdentifier[sdk.SchemaObjectIdentifier](),
					Description:      relatedResourceDescription("Row access policy name.", resources.RowAccessPolicy),
				},
				"on": {
					Type:     schema.TypeSet,
					Required: true,
					Elem: &schema.Schema{
						Type: schema.TypeString,
					},
					Description: "Defines which columns are affected by the policy.",
				},
			},
		},
		Description: "Specifies the row access policy to set on a event table.",
	},
	DescribeOutputAttributeName: {
		Type:        schema.TypeList,
		Computed:    true,
		Description: "Outputs the result of `DESCRIBE EVENT TABLE` for the given event table.",
		Elem: &schema.Resource{
			Schema: schemas.TableDescribeSchema,
		},
	},
	FullyQualifiedNameAttributeName: schemas.FullyQualifiedNameSchema,
}

func EventTable() *schema.Resource {
	deleteFunc := ResourceDeleteContextFunc(
		sdk.ParseSchemaObjectIdentifier,
		func(client *sdk.Client) DropSafelyFunc[sdk.SchemaObjectIdentifier] {
			return client.EventTables.DropSafely
		},
	)

	return &schema.Resource{
		SchemaVersion: 1,

		CreateContext: TrackingCreateWrapper(resources.EventTable, CreateEventTable(false)),
		ReadContext:   TrackingReadWrapper(resources.EventTable, ReadEventTable(true)),
		UpdateContext: TrackingUpdateWrapper(resources.EventTable, UpdateEventTable),
		DeleteContext: TrackingDeleteWrapper(resources.EventTable, deleteFunc),
		Description:   "Resource used to manage event table objects. For more information, check [event table documentation](https://docs.snowflake.com/sql-reference/sql/create-event-table).",

		CustomizeDiff: TrackingCustomDiffWrapper(resources.EventTable, customdiff.All(
			ComputedIfAnyAttributeChanged(eventTableSchema, ShowOutputAttributeName, "comment", "change_tracking"),
			ComputedIfAnyAttributeChanged(eventTableSchema, FullyQualifiedNameAttributeName, "name"),
		)),

		Schema: eventTableSchema,
		Importer: &schema.ResourceImporter{
			StateContext: TrackingImportWrapper(resources.EventTable, ImportEventTable),
		},

		Timeouts: defaultTimeouts,
	}
}

func ImportEventTable(ctx context.Context, d *schema.ResourceData, meta any) ([]*schema.ResourceData, error) {
	log.Printf("[DEBUG] Starting event table import")
	client := meta.(*provider.Context).Client
	id, err := sdk.ParseSchemaObjectIdentifier(d.Id())
	if err != nil {
		return nil, err
	}

	v, err := client.EventTables.ShowByID(ctx, id)
	if err != nil {
		return nil, err
	}
	if err := d.Set("name", id.Name()); err != nil {
		return nil, err
	}
	if err := d.Set("database", id.DatabaseName()); err != nil {
		return nil, err
	}
	if err := d.Set("schema", id.SchemaName()); err != nil {
		return nil, err
	}
	if err := d.Set("change_tracking", booleanStringFromBool(v.IsChangeTracking())); err != nil {
		return nil, err
	}

	return []*schema.ResourceData{d}, nil
}

type EventTableDataMetricFunctionConfig struct {
	DataMetricFunction sdk.SchemaObjectIdentifier
	On                 []sdk.Column
	ScheduleStatus     string
}

func CreateEventTable(orReplace bool) schema.CreateContextFunc {
	return func(ctx context.Context, d *schema.ResourceData, meta any) diag.Diagnostics {
		client := meta.(*provider.Context).Client
		databaseName := d.Get("database").(string)
		schemaName := d.Get("schema").(string)
		name := d.Get("name").(string)
		id := sdk.NewSchemaObjectIdentifier(databaseName, schemaName, name)

		req := sdk.NewCreateEventTableRequest(id)

		if err := copyGrantsAttributeCreate(d, orReplace, &req.OrReplace, &req.CopyGrants); err != nil {
			return diag.FromErr(err)
		}

		if v := d.Get("comment").(string); len(v) > 0 {
			req.WithComment(v)
		}

		if v := d.Get("data_retention_time_in_days").(int); v != IntDefault {
			req.WithDataRetentionTimeInDays(v)
		}

		if v := d.Get("max_data_extension_time_in_days").(int); v != IntDefault {
			req.WithMaxDataExtensionTimeInDays(v)
		}

		if v := d.Get("row_access_policy"); len(v.([]any)) > 0 {
			id, columns, err := extractPolicyWithColumnsSet(v, "on")
			if err != nil {
				return diag.FromErr(err)
			}
			req.WithRowAccessPolicy(*sdk.NewEventTableRowAccessPolicyRequest(id, columns))
		}

		err := client.EventTables.Create(ctx, req)
		if err != nil {
			return diag.FromErr(fmt.Errorf("error creating event table %v err = %w", id.Name(), err))
		}

		d.SetId(helpers.EncodeResourceIdentifier(id))

		if v := d.Get("change_tracking").(string); v != BooleanDefault {
			parsed, err := booleanStringToBool(v)
			if err != nil {
				return diag.FromErr(err)
			}

			err = client.EventTables.Alter(ctx, sdk.NewAlterEventTableRequest(id).WithSetChangeTracking(parsed))
			if err != nil {
				return diag.FromErr(fmt.Errorf("error setting change_tracking in event table %v err = %w", id.Name(), err))
			}
		}

		if v := d.Get("data_metric_schedule"); len(v.([]any)) > 0 {
			var req *sdk.EventTableSetDataMetricScheduleRequest
			dmsConfig := v.([]any)[0].(map[string]any)
			if v, ok := dmsConfig["minutes"]; ok && v.(int) > 0 {
				req = sdk.NewEventTableSetDataMetricScheduleRequest(fmt.Sprintf("%d MINUTE", v.(int)))
			} else if v, ok := dmsConfig["using_cron"]; ok {
				req = sdk.NewEventTableSetDataMetricScheduleRequest(fmt.Sprintf("USING CRON %s", v.(string)))
			}
			err := client.EventTables.Alter(ctx, sdk.NewAlterEventTableRequest(id).WithSetDataMetricSchedule(*req))
			if err != nil {
				return diag.FromErr(fmt.Errorf("error setting data metric schedule in event table %v err = %w", id.Name(), err))
			}
		}

		if v, ok := d.GetOk("data_metric_function"); ok {
			addedRaw, err := extractDataMetricFunctions(v.(*schema.Set).List())
			if err != nil {
				return diag.FromErr(err)
			}
			added := make([]sdk.EventTableDataMetricFunction, len(addedRaw))
			for i := range addedRaw {
				added[i] = sdk.EventTableDataMetricFunction{
					DataMetricFunction: addedRaw[i].DataMetricFunction,
					On:                 addedRaw[i].On,
				}
			}
			err = client.EventTables.Alter(ctx, sdk.NewAlterEventTableRequest(id).WithAddDataMetricFunction(*sdk.NewEventTableAddDataMetricFunctionRequest(added)))
			if err != nil {
				return diag.FromErr(fmt.Errorf("error adding data metric functions in event table %v err = %w", id.Name(), err))
			}
			changeSchedule := make([]sdk.EventTableModifyDataMetricFunction, 0, len(addedRaw))
			for i := range addedRaw {
				if addedRaw[i].ScheduleStatus != "" {
					expectedStatus, err := sdk.ToAllowedDataMetricScheduleStatusOption(addedRaw[i].ScheduleStatus)
					if err != nil {
						return diag.FromErr(err)
					}
					var statusCmd sdk.EventTableDataMetricScheduleStatusOperationOption
					switch expectedStatus {
					case sdk.DataMetricScheduleStatusStarted:
						statusCmd = sdk.EventTableDataMetricScheduleStatusOperationResume
					case sdk.DataMetricScheduleStatusSuspended:
						statusCmd = sdk.EventTableDataMetricScheduleStatusOperationSuspend
					default:
						return diag.FromErr(fmt.Errorf("unexpected data metric function status: %v", expectedStatus))
					}
					changeSchedule = append(changeSchedule, sdk.EventTableModifyDataMetricFunction{
						DataMetricFunction: addedRaw[i].DataMetricFunction,
						On:                 addedRaw[i].On,
						EventTableDataMetricScheduleStatusOperationOption: statusCmd,
					})
				}
			}
			if len(changeSchedule) > 0 {
				err = client.EventTables.Alter(ctx, sdk.NewAlterEventTableRequest(id).WithModifyDataMetricFunction(*sdk.NewEventTableModifyDataMetricFunctionsRequest(changeSchedule)))
				if err != nil {
					return diag.FromErr(fmt.Errorf("error adding data metric functions in event table %v err = %w", id.Name(), err))
				}
			}
		}

		return ReadEventTable(false)(ctx, d, meta)
	}
}

func extractDataMetricFunctionsForEventTable(v any) (dmfs []EventTableDataMetricFunctionConfig, err error) {
	for _, v := range v.([]any) {
		config := v.(map[string]any)
		columnsRaw := expandStringList(config["on"].(*schema.Set).List())
		columns := make([]sdk.Column, len(columnsRaw))
		for i := range columnsRaw {
			columns[i] = sdk.Column{Value: columnsRaw[i]}
		}
		id, err := sdk.ParseSchemaObjectIdentifier(config["function_name"].(string))
		if err != nil {
			return nil, err
		}
		dmfs = append(dmfs, EventTableDataMetricFunctionConfig{
			DataMetricFunction: id,
			On:                 columns,
			ScheduleStatus:     config["schedule_status"].(string),
		})
	}
	return
}

func ReadEventTable(withExternalChangesMarking bool) schema.ReadContextFunc {
	return func(ctx context.Context, d *schema.ResourceData, meta any) diag.Diagnostics {
		client := meta.(*provider.Context).Client
		id, err := sdk.ParseSchemaObjectIdentifier(d.Id())
		if err != nil {
			return diag.FromErr(err)
		}

		eventTable, err := client.EventTables.ShowByIDSafely(ctx, id)
		if err != nil {
			if errors.Is(err, sdk.ErrObjectNotFound) {
				d.SetId("")
				return diag.Diagnostics{
					diag.Diagnostic{
						Severity: diag.Warning,
						Summary:  "Failed to query event table. Marking the resource as removed.",
						Detail:   fmt.Sprintf("Event table id: %s, Err: %s", id.FullyQualifiedName(), err),
					},
				}
			}
			return diag.FromErr(err)
		}

		if err := d.Set(FullyQualifiedNameAttributeName, id.FullyQualifiedName()); err != nil {
			return diag.FromErr(err)
		}
		if err = d.Set("comment", eventTable.Comment); err != nil {
			return diag.FromErr(err)
		}
		if withExternalChangesMarking {
			if err = handleExternalChangesToObjectInShow(d,
				outputMapping{"change_tracking", "change_tracking", eventTable.IsChangeTracking(), booleanStringFromBool(eventTable.IsChangeTracking()), func(x any) any {
					return x.(string) == "ON"
				}},
			); err != nil {
				return diag.FromErr(err)
			}
		}
		if err = setStateToValuesFromConfig(d, eventTableSchema, []string{
			"change_tracking",
		}); err != nil {
			return diag.FromErr(err)
		}
		policyRefs, err := client.PolicyReferences.GetForEntity(ctx, sdk.NewGetForEntityPolicyReferenceRequest(id, sdk.PolicyEntityDomainTable))
		if err != nil {
			return diag.FromErr(fmt.Errorf("getting policy references for (event) table: %w", err))
		}
		err = handlePolicyReferences(policyRefs, d)
		if err != nil {
			return diag.FromErr(err)
		}
		err = handleDataMetricFunctions(ctx, client, id, d)
		if err != nil {
			return diag.FromErr(err)
		}

		// describeResult, err := client.EventTables.Describe(ctx, eventTable.ID())
		// if err != nil {
		// 	log.Printf("[DEBUG] describing event table: %s, err: %s", id.FullyQualifiedName(), err)
		// } else {
		// 	if err = d.Set(DescribeOutputAttributeName, schemas.EventTableDescriptionToSchema(describeResult)); err != nil {
		// 		return diag.FromErr(err)
		// 	}
		// }

		if err = d.Set(ShowOutputAttributeName, []map[string]any{schemas.EventTableToSchema(eventTable)}); err != nil {
			return diag.FromErr(err)
		}
		return nil
	}
}

func UpdateEventTable(ctx context.Context, d *schema.ResourceData, meta any) diag.Diagnostics {
	client := meta.(*provider.Context).Client
	id, err := sdk.ParseSchemaObjectIdentifier(d.Id())
	if err != nil {
		return diag.FromErr(err)
	}

	if d.HasChange("name") {
		newId := sdk.NewSchemaObjectIdentifierInSchema(id.SchemaId(), d.Get("name").(string))

		err := client.EventTables.Alter(ctx, sdk.NewAlterEventTableRequest(id).WithRenameTo(newId))
		if err != nil {
			return diag.FromErr(fmt.Errorf("error renaming event table %v err = %w", d.Id(), err))
		}

		d.SetId(helpers.EncodeResourceIdentifier(newId))
		id = newId
	}

	if d.HasChange("comment") {
		if comment := d.Get("comment").(string); comment == "" {
			err := client.EventTables.Alter(ctx, sdk.NewAlterEventTableRequest(id).WithUnsetComment(true))
			if err != nil {
				return diag.FromErr(fmt.Errorf("error unsetting comment for event table %v", d.Id()))
			}
		} else {
			err := client.EventTables.Alter(ctx, sdk.NewAlterEventTableRequest(id).WithSetComment(comment))
			if err != nil {
				return diag.FromErr(fmt.Errorf("error setting comment for event table %v", d.Id()))
			}
		}
	}

	if d.HasChange("change_tracking") {
		if v := d.Get("change_tracking").(string); v != BooleanDefault {
			parsed, err := booleanStringToBool(v)
			if err != nil {
				return diag.FromErr(err)
			}
			err = client.EventTables.Alter(ctx, sdk.NewAlterEventTableRequest(id).WithSetChangeTracking(parsed))
			if err != nil {
				return diag.FromErr(fmt.Errorf("error setting change_tracking for event table %v: %w", d.Id(), err))
			}
		} else {
			// No UNSET for CHANGE_TRACKING, so set false instead.
			err := client.EventTables.Alter(ctx, sdk.NewAlterEventTableRequest(id).WithSetChangeTracking(false))
			if err != nil {
				return diag.FromErr(fmt.Errorf("error unsetting change_tracking for event table %v: %w", d.Id(), err))
			}
		}
	}

	if d.HasChange("data_metric_schedule") {
		if v := d.Get("data_metric_schedule"); len(v.([]any)) > 0 {
			var req *sdk.EventTableSetDataMetricScheduleRequest
			dmsConfig := v.([]any)[0].(map[string]any)
			if v := dmsConfig["minutes"]; v.(int) > 0 {
				req = sdk.NewEventTableSetDataMetricScheduleRequest(fmt.Sprintf("%d MINUTE", v.(int)))
			} else if v, ok := dmsConfig["using_cron"]; ok {
				req = sdk.NewEventTableSetDataMetricScheduleRequest(fmt.Sprintf("USING CRON %s", v.(string)))
			}
			err := client.EventTables.Alter(ctx, sdk.NewAlterEventTableRequest(id).WithSetDataMetricSchedule(*req))
			if err != nil {
				return diag.FromErr(fmt.Errorf("error setting data metric schedule in event table %v err = %w", id.Name(), err))
			}
		} else {
			err := client.EventTables.Alter(ctx, sdk.NewAlterEventTableRequest(id).WithUnsetDataMetricSchedule(*sdk.NewEventTableUnsetDataMetricScheduleRequest()))
			if err != nil {
				return diag.FromErr(fmt.Errorf("error unsetting data metric schedule in event table %v err = %w", id.Name(), err))
			}
		}
	}

	if d.HasChange("data_metric_function") {
		old, new := d.GetChange("data_metric_function")
		removedRaw, addedRaw := old.(*schema.Set).List(), new.(*schema.Set).List()
		addedConfigs, err := extractDataMetricFunctionsForEventTable(addedRaw)
		if err != nil {
			return diag.FromErr(err)
		}
		removedConfigs, err := extractDataMetricFunctionsForEventTable(removedRaw)
		if err != nil {
			return diag.FromErr(err)
		}

		addedConfigsCopy := slices.Clone(addedConfigs)
		statusChangeConfig := make([]EventTableDataMetricFunctionConfig, 0)

		for i, addedConfig := range addedConfigsCopy {
			removedConfigDeleteIndex := slices.IndexFunc(removedConfigs, func(removedConfig EventTableDataMetricFunctionConfig) bool {
				return slices.Equal(addedConfig.On, removedConfig.On) &&
					addedConfig.DataMetricFunction.FullyQualifiedName() == removedConfig.DataMetricFunction.FullyQualifiedName() &&
					addedConfig.ScheduleStatus != removedConfig.ScheduleStatus
			})
			if removedConfigDeleteIndex != -1 {
				addedConfigs = append(addedConfigs[:i], addedConfigs[i+1:]...)
				removedConfigs = append(removedConfigs[:removedConfigDeleteIndex], removedConfigs[removedConfigDeleteIndex+1:]...)
				statusChangeConfig = append(statusChangeConfig, addedConfigsCopy[i])
			}
		}

		if len(removedConfigs) > 0 {
			removed := make([]sdk.EventTableDataMetricFunction, len(removedConfigs))
			for i := range removedConfigs {
				removed[i] = sdk.EventTableDataMetricFunction{
					DataMetricFunction: removedConfigs[i].DataMetricFunction,
					On:                 removedConfigs[i].On,
				}
			}
			err := client.EventTables.Alter(ctx, sdk.NewAlterEventTableRequest(id).WithDropDataMetricFunction(*sdk.NewEventTableDropDataMetricFunctionRequest(removed)))
			if err != nil {
				return diag.FromErr(fmt.Errorf("error adding data metric functions in event table %v err = %w", id.Name(), err))
			}
		}

		if len(addedConfigs) > 0 {
			added := make([]sdk.EventTableDataMetricFunction, len(addedConfigs))
			for i := range addedConfigs {
				added[i] = sdk.EventTableDataMetricFunction{
					DataMetricFunction: addedConfigs[i].DataMetricFunction,
					On:                 addedConfigs[i].On,
				}
			}
			err := client.EventTables.Alter(ctx, sdk.NewAlterEventTableRequest(id).WithAddDataMetricFunction(*sdk.NewEventTableAddDataMetricFunctionRequest(added)))
			if err != nil {
				return diag.FromErr(fmt.Errorf("error adding data metric functions in event table %v err = %w", id.Name(), err))
			}
		}

		if len(statusChangeConfig) > 0 {
			changeSchedule := make([]sdk.EventTableModifyDataMetricFunction, 0, len(statusChangeConfig))
			for i := range statusChangeConfig {
				if statusChangeConfig[i].ScheduleStatus != "" {
					expectedStatus, err := sdk.ToAllowedDataMetricScheduleStatusOption(statusChangeConfig[i].ScheduleStatus)
					if err != nil {
						return diag.FromErr(err)
					}
					var statusCmd sdk.EventTableDataMetricScheduleStatusOperationOption
					switch expectedStatus {
					case sdk.DataMetricScheduleStatusStarted:
						statusCmd = sdk.EventTableDataMetricScheduleStatusOperationResume
					case sdk.DataMetricScheduleStatusSuspended:
						statusCmd = sdk.EventTableDataMetricScheduleStatusOperationSuspend
					default:
						return diag.FromErr(fmt.Errorf("unexpected data metric function status: %v", expectedStatus))
					}
					changeSchedule = append(changeSchedule, sdk.EventTableModifyDataMetricFunction{
						DataMetricFunction: statusChangeConfig[i].DataMetricFunction,
						On:                 statusChangeConfig[i].On,
						EventTableDataMetricScheduleStatusOperationOption: statusCmd,
					})
				}
			}
			err = client.EventTables.Alter(ctx, sdk.NewAlterEventTableRequest(id).WithModifyDataMetricFunction(*sdk.NewEventTableModifyDataMetricFunctionsRequest(changeSchedule)))
			if err != nil {
				return diag.FromErr(fmt.Errorf("error adding data metric functions in event table %v err = %w", id.Name(), err))
			}
		}
	}

	if d.HasChange("row_access_policy") {
		var addReq *sdk.EventTableAddRowAccessPolicyRequest
		var dropReq *sdk.EventTableDropRowAccessPolicyRequest

		oldRaw, newRaw := d.GetChange("row_access_policy")
		if len(oldRaw.([]any)) > 0 {
			oldId, _, err := extractPolicyWithColumnsSet(oldRaw, "on")
			if err != nil {
				return diag.FromErr(err)
			}
			dropReq = sdk.NewEventTableDropRowAccessPolicyRequest(oldId)
		}
		if len(newRaw.([]any)) > 0 {
			newId, newColumns, err := extractPolicyWithColumnsSet(newRaw, "on")
			if err != nil {
				return diag.FromErr(err)
			}
			addReq = sdk.NewEventTableAddRowAccessPolicyRequest(newId, newColumns)
		}
		req := sdk.NewAlterEventTableRequest(id)
		if addReq != nil && dropReq != nil { // nolint
			req.WithDropAndAddRowAccessPolicy(*sdk.NewEventTableDropAndAddRowAccessPolicyRequest(*dropReq, *addReq))
		} else if addReq != nil {
			req.WithAddRowAccessPolicy(*addReq)
		} else if dropReq != nil {
			req.WithDropRowAccessPolicy(*dropReq)
		}
		err := client.EventTables.Alter(ctx, req)
		if err != nil {
			return diag.FromErr(fmt.Errorf("error altering row_access_policy for event table %v: %w", d.Id(), err))
		}
	}

	return ReadEventTable(false)(ctx, d, meta)
}
