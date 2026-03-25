// Copyright 2020 Hand Team
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package config

import (
	"fmt"
	"github.com/prometheus/alertmanager/timeinterval"
	"log"
	"os"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unsafe"

	"github.com/jinzhu/gorm"
	// mysql driver
	// _ "github.com/go-sql-driver/mysql"
	_ "github.com/jinzhu/gorm/dialects/mysql"
	"github.com/prometheus/common/model"
)

var (
	_HpfmDbURL string = GetEnvDefault("HPFM_DB_URL", fmt.Sprintf("%s:%s@tcp(%s:%s)/%s?charset=utf8mb4&parseTime=true&loc=Local", "hzero", "hzero", "172.23.16.42", "3306", "hzero_platform"))
	_HpfmDb    *gorm.DB
	_HpfmErr   error

	_HaltDbURL string = GetEnvDefault("HALT_DB_URL", fmt.Sprintf("%s:%s@tcp(%s:%s)/%s?charset=utf8mb4&parseTime=true&loc=Local", "hzero", "hzero", "172.23.16.42", "3306", "hzero_alert"))
	_HaltDb    *gorm.DB
	_HaltErr   error

	_HmsgDbURL string = GetEnvDefault("HMSG_DB_URL", fmt.Sprintf("%s:%s@tcp(%s:%s)/%s?charset=utf8mb4&parseTime=true&loc=Local", "hzero", "hzero", "172.23.16.42", "3306", "hzero_message"))
	_HmsgDb    *gorm.DB
	_HmsgErr   error

	_TenantMap  map[int64]Tenant = make(map[int64]Tenant, 0)
	_WebHookAPI string           = GetEnvDefault("AM_WEBHOOK_API", "http://hzerodevb.saas.hand-china.com/halt/v1/alert-messages/webhook")

	// Driver
	driver = GetEnvDefault("DB_DRIVER", "mysql")
)

// GetEnvDefault get env or default
func GetEnvDefault(key string, defVal string) string {
	val, ok := os.LookupEnv(key)
	if !ok {
		return defVal
	}
	return val
}

// AlertRoute is alertmanager route struct
type AlertRoute struct {
	AlertRouteId         int64
	AlertRouteCode       string
	ContinueFlag         bool
	GroupBy              string
	GroupWait            int
	GroupInterval        int
	RepeatInterval       int
	TenantId             int64
	TenantNum            string `gorm:"-"`
	ParentId             int64
	SendConfigId         int64
	SendConfigCode       string `gorm:"-"`
	ReceiverGroupId      int64
	ReceiverGroupCode    string `gorm:"-"`
	Route                *Route
	MuteTimeInterval     string
	ActiveTimeInterval   string
	SendResolvedConfigId int64
}

// AlertMatch match labels
type AlertMatch struct {
	MatchType      string
	MatchCode      string
	MatchValue     string
	MatchRegexFlag bool
	UseCode        string
	UseId          int64
	UseType        string
	TenantId       int64
}

// SendConfig msg send config
type SendConfig struct {
	MessageCode string
}

// ReceiverConfig msg receiver config
type ReceiverConfig struct {
	ReceiverCode string `gorm:"column:type_code"`
}

// Tenant tenant info
type Tenant struct {
	TenantId  int64
	TenantNum string
}

type AlertInhibit struct {
	AlertInhibitId   int64
	TenantId         int64
	AlertInhibitCode string
	AlertInhibitName string
	LabelMatch       string
}

type AlertTimeInterval struct {
	TimeIntervalId   int64
	TimeIntervalCode string
	TimeIntervalName string
	TenantId         int64
	TenantNum        string `gorm:"-"`
}

type AlertTimeIntervalLine struct {
	TimeIntervalLineId int64
	TimeIntervalId     int64
	Years              string
	Months             string
	DaysOfMonth        string
	Weekdays           string
	Times              string
	Location           string
}

// TableName 设置表名为halt_alert_route
func (AlertRoute) TableName() string {
	if driver == "dm" {
		return "HALT_ALERT_ROUTE"
	}
	return "halt_alert_route"
}

// TableName alert match
func (AlertMatch) TableName() string {
	if driver == "dm" {
		return "HALT_ALERT_MATCH"
	}
	return "halt_alert_match"
}

// TableName send config table
func (SendConfig) TableName() string {
	if driver == "dm" {
		return "HMSG_TEMPLATE_SERVER"
	}
	return "hmsg_template_server"
}

// TableName receiver config table
func (ReceiverConfig) TableName() string {
	if driver == "dm" {
		return "HMSG_RECEIVER_TYPE"
	}
	return "hmsg_receiver_type"
}

// TableName tenant table
func (Tenant) TableName() string {
	if driver == "dm" {
		return "HPFM_TENANT"
	}
	return "hpfm_tenant"
}

// TableName alert inhibit table
func (AlertInhibit) TableName() string {
	if driver == "dm" {
		return "HALT_ALERT_INHIBIT"
	}
	return "halt_alert_inhibit"
}

// TableName 设置表名为halt_alert_route
func (AlertTimeInterval) TableName() string {
	if driver == "dm" {
		return "HALT_ALERT_TIME_INTERVAL"
	}
	return "halt_alert_time_interval"
}

// TableName 设置表名为halt_alert_time_interval_line
func (AlertTimeIntervalLine) TableName() string {
	if driver == "dm" {
		return "HALT_ALERT_TIME_INTERVAL_LINE"
	}
	return "halt_alert_time_interval_line"
}

func init() {

	// HPFM
	_HpfmDb, _HpfmErr = gorm.Open(driver, _HpfmDbURL)

	if _HpfmErr != nil {
		log.Fatalf("Open database msg with error: %s\n", _HpfmErr)
	}

	// HMSG
	_HmsgDb, _HmsgErr = gorm.Open(driver, _HmsgDbURL)

	if _HmsgErr != nil {
		log.Fatalf("Open database msg with error: %s\n", _HmsgErr)
	}

	// HALT
	_HaltDb, _HaltErr = gorm.Open(driver, _HaltDbURL)

	if _HaltErr != nil {
		log.Fatalf("Open database alert with error: %s\n", _HaltErr)
	}

	// Tenants
	//var allTenant []Tenant
	//_HpfmDb.Find(&allTenant)
	//
	//for _, v := range allTenant {
	//	_TenantMap[v.TenantId] = v
	//}
}

// getTenant return tenant
func getTenant(tenantId int64) Tenant {
	// update by sprong, 修复新增租户报错问题
	var ret Tenant
	_HpfmDb.Where("tenant_id = ?", tenantId).First(&ret)
	return ret
	//if v, ok := _TenantMap[tenantId]; ok {
	//	return v
	//}
	//return Tenant{}
}

// GetRoute Get alert route from db
func GetRoute() ([]*Route, map[string]WebhookConfig, error) {
	// Query List
	var route []*AlertRoute
	_HaltDb.Find(&route)

	return convertRoute(route)
}

// GetInhibit get alert inhibit rule
func GetInhibit() ([]InhibitRule, error) {
	var inhibit []*AlertInhibit
	_HaltDb.Find(&inhibit)

	return convertInhibit(inhibit)
}

// getRouteMatch return match and match regex
func getRouteMatch(route *AlertRoute) []AlertMatch {
	// Query
	var ret []AlertMatch
	_HaltDb.Where("tenant_id = ? and use_code = ? and use_id = ?", route.TenantId, "ROUTE", route.AlertRouteId).Find(&ret)
	return ret
}

// getInhibitMatch return match and match regex
func getInhibitMatch(Inhibit *AlertInhibit) []AlertMatch {
	// Query
	var ret []AlertMatch
	_HaltDb.Where("tenant_id = ? and use_code = ? and use_id = ?", Inhibit.TenantId, "INHIBIT", Inhibit.AlertInhibitId).Find(&ret)
	return ret
}

// getSendConfig return send config
func getSendConfig(route *AlertRoute) (ret SendConfig) {
	_HmsgDb.Where("temp_server_id = ?", route.SendConfigId).First(&ret)

	return
}

// getSendConfig return resolved config
func getResolvedSendConfig(route *AlertRoute) (ret SendConfig) {
	_HmsgDb.Where("temp_server_id = ?", route.SendResolvedConfigId).First(&ret)

	return
}

// getReceiverConfig return receiver group config
func getReceiverConfig(route *AlertRoute) (ret ReceiverConfig) {
	_HmsgDb.Where("receiver_type_id = ?", route.ReceiverGroupId).First(&ret)

	return
}

// convertRoute convert local alert route to alert manager route
func convertRoute(data []*AlertRoute) ([]*Route, map[string]WebhookConfig, error) {
	var ret []*Route = make([]*Route, 0, len(data))
	var retWebhook map[string]WebhookConfig = make(map[string]WebhookConfig, 0)

	for _, v := range data {
		var item Route

		// tenant
		tenant := getTenant(v.TenantId)

		// receiver
		sendConfig := getSendConfig(v)
		resolvedSendConfig := getResolvedSendConfig(v)
		receiverConfig := getReceiverConfig(v)
		//receiverName := fmt.Sprintf("%d.%s.%s", v.TenantId, sendConfig.MessageCode, receiverConfig.ReceiverCode)
		receiverName := fmt.Sprintf("%s.%s", tenant.TenantNum, v.AlertRouteCode)
		// item.Receiver = "web.hook"
		item.Receiver = receiverName

		// New Webhook
		if _, ok := retWebhook[receiverName]; !ok {
			webhookConfig := DefaultWebhookConfig
			webhookConfig.URL = SecretTemplateURL(fmt.Sprintf("%s?messageCode=%s&resolvedMessageCode=%s&receiverGroupCode=%s&tenantId=%d", _WebHookAPI, sendConfig.MessageCode, resolvedSendConfig.MessageCode, receiverConfig.ReceiverCode, v.TenantId))
			retWebhook[receiverName] = webhookConfig
		}

		// group by
		if v.GroupBy != "" {
			item.GroupByStr = strings.Split(v.GroupBy, ",")
			for _, l := range item.GroupByStr {
				if l == "..." {
					item.GroupByAll = true
				} else {
					labelName := model.LabelName(l)
					if !labelName.IsValid() {
						return []*Route{}, map[string]WebhookConfig{}, fmt.Errorf("invalid label name %q in group_by list", l)
					}
					item.GroupBy = append(item.GroupBy, labelName)
				}
			}
		} else {
			item.GroupByStr = append(item.GroupByStr, "...")
			item.GroupByAll = true
		}

		// match & match regex
		if item.Match == nil {
			item.Match = make(map[string]string, 0)
		}

		// TenantNum
		item.Match["tenant_num"] = tenant.TenantNum

		if item.MatchRE == nil {
			item.MatchRE = make(map[string]Regexp, 0)
		}

		match := getRouteMatch(v)
		if len(match) != 0 {
			for _, m := range match {
				if m.MatchRegexFlag {
					// Regex
					regex, err := regexp.Compile("^(?:" + m.MatchValue + ")$")
					if err != nil {
						fmt.Errorf("invalid regex match")
					}
					rx := Regexp{
						Regexp: regex}
					SetStructPtrUnExportedStrField(&rx, "original", m.MatchValue)

					item.MatchRE[m.MatchCode] = rx
				} else {
					// Exact
					item.Match[m.MatchCode] = m.MatchValue
				}
			}
		}

		// continue
		item.Continue = v.ContinueFlag

		// group wait
		if v.GroupWait != 0 {
			local, _ := model.ParseDuration(fmt.Sprintf("%ss", strconv.Itoa(v.GroupWait)))
			item.GroupWait = &local
		}

		// group interval
		if v.GroupInterval != 0 {
			local, _ := model.ParseDuration(fmt.Sprintf("%sm", strconv.Itoa(v.GroupInterval)))
			item.GroupInterval = &local
		}

		// repeat interval
		if v.RepeatInterval != 0 {
			local, _ := model.ParseDuration(fmt.Sprintf("%sh", strconv.Itoa(v.RepeatInterval)))
			item.RepeatInterval = &local
		}
		if v.MuteTimeInterval != "" {
			muteTimeSplit := strings.Split(v.MuteTimeInterval, ",")
			for i, muteTime := range muteTimeSplit {
				muteTimeSplit[i] = fmt.Sprintf("%s.%s", tenant.TenantNum, muteTime)
			}
			item.MuteTimeIntervals = muteTimeSplit

		}
		if v.ActiveTimeInterval != "" {
			activeTimeSplit := strings.Split(v.ActiveTimeInterval, ",")
			for i, activeTime := range activeTimeSplit {
				activeTimeSplit[i] = fmt.Sprintf("%s.%s", tenant.TenantNum, activeTime)
			}
			item.ActiveTimeIntervals = activeTimeSplit

		}
		if v.ParentId == -1 {
			// 根节点
			ret = append(ret, &item)
		}
		v.Route = &item
	}

	// 构造树形结构
	buildRouteTree(data)

	return ret, retWebhook, nil
}

// GetStructPtrUnExportedField 获取非导出字段
func GetStructPtrUnExportedField(source interface{}, fieldName string) reflect.Value {
	// 获取非导出字段反射对象
	v := reflect.ValueOf(source).Elem().FieldByName(fieldName)
	// 构建指向该字段的可寻址（addressable）反射对象
	return reflect.NewAt(v.Type(), unsafe.Pointer(v.UnsafeAddr())).Elem()
}

// SetStructPtrUnExportedStrField 设置非导出字段值, source must be address of type
func SetStructPtrUnExportedStrField(source interface{}, fieldName string, fieldVal interface{}) (err error) {
	v := GetStructPtrUnExportedField(source, fieldName)
	rv := reflect.ValueOf(fieldVal)
	if v.Kind() != rv.Kind() {
		return fmt.Errorf("invalid kind: expected kind %v, got kind: %v", v.Kind(), rv.Kind())
	}
	// 修改非导出字段值
	v.Set(rv)
	return nil
}

// buildRouteTree build route tree
func buildRouteTree(data []*AlertRoute) {
	for _, v := range data {
		for _, n := range data {
			if n.AlertRouteId == v.ParentId {
				if n.Route.Routes == nil {
					n.Route.Routes = make([]*Route, 0)
				}
				n.Route.Routes = append(n.Route.Routes, v.Route)
			}
		}
	}
}

// convertInhibit convert alert inhibit to rule
func convertInhibit(data []*AlertInhibit) (ret []InhibitRule, err error) {
	for _, v := range data {
		var item InhibitRule

		// tenant
		tenant := getTenant(v.TenantId)

		// source match & match regex
		if item.SourceMatch == nil {
			item.SourceMatch = make(map[string]string, 0)
			// TenantNum
			item.SourceMatch["tenant_num"] = tenant.TenantNum
		}

		if item.SourceMatchRE == nil {
			item.SourceMatchRE = make(map[string]Regexp, 0)
		}

		// target match & match regex
		if item.TargetMatch == nil {
			item.TargetMatch = make(map[string]string, 0)
			// TenantNum
			item.TargetMatch["tenant_num"] = tenant.TenantNum
		}

		if item.TargetMatchRE == nil {
			item.TargetMatchRE = make(map[string]Regexp, 0)
		}

		match := getInhibitMatch(v)
		if len(match) != 0 {
			for _, m := range match {
				if m.MatchRegexFlag {
					// Regex
					regex, err := regexp.Compile("^(?:" + m.MatchValue + ")$")
					if err != nil {
						fmt.Errorf("invalid regex match")
					}
					rx := Regexp{
						Regexp: regex}
					SetStructPtrUnExportedStrField(&rx, "original", m.MatchValue)

					if m.UseType == "SOURCE" {
						item.SourceMatchRE[m.MatchCode] = rx
					} else {
						item.TargetMatchRE[m.MatchCode] = rx
					}

				} else {
					// Exact
					if m.UseType == "SOURCE" {
						item.SourceMatch[m.MatchCode] = m.MatchValue
					} else {
						item.TargetMatch[m.MatchCode] = m.MatchValue
					}
				}
			}
		}

		// Equal
		if v.LabelMatch != "" {
			var labelNames []string
			l := strings.Split(v.LabelMatch, ",")
			for _, m := range l {
				labelNames = append(labelNames, m)
			}
			item.Equal = labelNames
		}

		ret = append(ret, item)
	}

	return
}

func GetAlertTimeInterval() ([]TimeInterval, error) {
	// Query List
	var timeInterval []*AlertTimeInterval
	_HaltDb.Find(&timeInterval)

	return convertTimeInterval(timeInterval)
}

func convertTimeInterval(alertTimeIntervals []*AlertTimeInterval) ([]TimeInterval, error) {
	// tenant := getTenant(v.TenantId)
	if len(alertTimeIntervals) <= 0 {
		return make([]TimeInterval, 0), nil
	}
	var tenantMap = make(map[int64]*Tenant)
	var timeIntervals = make([]TimeInterval, 0, len(alertTimeIntervals))
	allTimeIntervalLines, _ := GetAlertTimeIntervalLine()
	for _, alertTimeInterval := range alertTimeIntervals {
		var timeInterval TimeInterval
		tenant := tenantMap[alertTimeInterval.TenantId]
		if tenantMap[alertTimeInterval.TenantId] == nil {
			tenantRes := getTenant(alertTimeInterval.TenantId)
			tenantMap[alertTimeInterval.TenantId] = &tenantRes
			tenant = &tenantRes
		}
		timeInterval.Name = fmt.Sprintf("%s.%s", tenant.TenantNum, alertTimeInterval.TimeIntervalCode)
		var intervals []timeinterval.TimeInterval
		if len(allTimeIntervalLines) >= 0 {
			for _, timeIntervalLine := range allTimeIntervalLines {
				if timeIntervalLine.TimeIntervalId == alertTimeInterval.TimeIntervalId {
					intervals = append(intervals, timeinterval.TimeInterval{
						Times:       convertTimes(timeIntervalLine.Times),
						Years:       convertYears(timeIntervalLine.Years),
						Months:      convertMonths(timeIntervalLine.Months),
						DaysOfMonth: convertDaysOfMonth(timeIntervalLine.DaysOfMonth),
						Weekdays:    convertWeekdays(timeIntervalLine.Weekdays),
						Location:    convertLocation(timeIntervalLine.Location),
					})
				}
			}
		}
		timeInterval.TimeIntervals = intervals
		timeIntervals = append(timeIntervals, timeInterval)
	}
	return timeIntervals, nil
}

func convertLocation(in string) *timeinterval.Location {
	if in == "" {
		in = "Asia/Shanghai"
		return nil
	}
	location, err := time.LoadLocation(in)
	if err != nil {
		log.Printf("Error loading location %s, error:%s\n", in, err.Error())
		return nil
	}
	return &timeinterval.Location{
		Location: location,
	}
}

func convertYears(in string) []timeinterval.YearRange {
	inclusiveRange := convertInclusiveRange(in)
	var yearRanges []timeinterval.YearRange
	for _, inclusive := range inclusiveRange {
		yearRanges = append(yearRanges, timeinterval.YearRange{
			InclusiveRange: inclusive,
		})
	}
	return yearRanges
}
func convertMonths(in string) []timeinterval.MonthRange {
	inclusiveRange := convertInclusiveRange(in)
	var monthRanges []timeinterval.MonthRange
	for _, inclusive := range inclusiveRange {
		monthRanges = append(monthRanges, timeinterval.MonthRange{
			InclusiveRange: inclusive,
		})
	}
	return monthRanges
}
func convertWeekdays(in string) []timeinterval.WeekdayRange {
	inclusiveRange := convertInclusiveRange(in)
	var weekdayRanges []timeinterval.WeekdayRange
	for _, inclusive := range inclusiveRange {
		weekdayRanges = append(weekdayRanges, timeinterval.WeekdayRange{
			InclusiveRange: inclusive,
		})
	}
	return weekdayRanges
}
func convertDaysOfMonth(in string) []timeinterval.DayOfMonthRange {
	inclusiveRange := convertInclusiveRange(in)
	var daysOfMonthRanges []timeinterval.DayOfMonthRange
	for _, inclusive := range inclusiveRange {
		daysOfMonthRanges = append(daysOfMonthRanges, timeinterval.DayOfMonthRange{
			InclusiveRange: inclusive,
		})
	}
	return daysOfMonthRanges
}

func convertInclusiveRange(inStr string) []timeinterval.InclusiveRange {
	inRanges := make([]timeinterval.InclusiveRange, 0)
	if inStr == "" {
		return inRanges
	}
	var inSplit = strings.Split(inStr, ",")
	if len(inSplit) <= 0 {
		return inRanges
	}
	for _, in := range inSplit {
		begin, err := strconv.Atoi(in)
		if err != nil {
			log.Printf("Error converting %s to int", in)
			begin = 0
		}
		inRanges = append(inRanges, timeinterval.InclusiveRange{
			Begin: begin,
			End:   begin,
		})
	}
	return inRanges
}

func convertTimes(times string) []timeinterval.TimeRange {
	var timeSplit = strings.Split(times, ",")
	if len(timeSplit) <= 0 {

	}
	timeRanges := make([]timeinterval.TimeRange, 0)
	for _, timeStr := range timeSplit {
		var startEndSplit = strings.Split(timeStr, "-")
		if len(startEndSplit) >= 0 {
			timeRanges = append(timeRanges, timeinterval.TimeRange{
				StartMinute: parseTime(startEndSplit[0]),
				EndMinute:   parseTime(startEndSplit[1]),
			})
		}
	}
	return timeRanges
}

func parseTime(in string) int {
	timestampComponents := strings.Split(in, ":")
	if len(timestampComponents) != 2 {
		log.Printf("invalid timestamp format: %s\n", in)
		return 0
	}
	timeStampHours, err := strconv.Atoi(timestampComponents[0])
	if err != nil {
		log.Printf("invalid timestamp format: %s\n", in)
		return 0
	}
	timeStampMinutes, err := strconv.Atoi(timestampComponents[1])
	if err != nil {
		log.Printf("invalid timestamp format: %s\n", in)
		return 0
	}
	if timeStampHours < 0 || timeStampHours > 24 || timeStampMinutes < 0 || timeStampMinutes > 60 {
		log.Printf("invalid timestamp format: %s\n", in)
		return 0
	}
	// Timestamps are stored as minutes elapsed in the day, so multiply hours by 60.
	mins := timeStampHours*60 + timeStampMinutes
	return mins
}

func GetAlertTimeIntervalLine() ([]*AlertTimeIntervalLine, error) {
	// Query List
	var timeIntervalLine []*AlertTimeIntervalLine
	_HaltDb.Find(&timeIntervalLine)

	return timeIntervalLine, nil
}
