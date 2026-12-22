package mongodb

import (
	"context"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/reasonr-lang/reasonr-engine/port"
)

var _ port.TelemetryStore = (*Store)(nil)

// switchDoc is a run-time switch of the logs or the traces (rt_telemetry).
type switchDoc struct {
	Key     string     `bson:"key"`
	Tenant  string     `bson:"tenant"`
	Context string     `bson:"context"`
	Method  string     `bson:"method"`
	Value   string     `bson:"value"`
	Expires *time.Time `bson:"expires,omitempty"`
}

// switchLogDoc is an entry of the switches' journal (rt_telemetry_log).
type switchLogDoc struct {
	Switch switchDoc `bson:"switch"`
	At     time.Time `bson:"at"`
	By     string    `bson:"by"`
	Old    string    `bson:"old"`
	Reset  bool      `bson:"reset"`
	Seq    int64     `bson:"seq"` // the order of entries with one at
}

func switchID(key string, sc port.TelemetryScope) bson.D {
	return bson.D{{Key: "k", Value: key}, {Key: "t", Value: string(sc.Tenant)}, {Key: "c", Value: sc.Context}, {Key: "m", Value: sc.Method}}
}

func scopeFilter(sc port.TelemetryScope) bson.D {
	return bson.D{{Key: "tenant", Value: string(sc.Tenant)}, {Key: "context", Value: sc.Context}, {Key: "method", Value: sc.Method}}
}

func (d switchDoc) scope() port.TelemetryScope {
	return port.TelemetryScope{Tenant: port.Tenant(d.Tenant), Context: d.Context, Method: d.Method}
}

func expiry(t *time.Time) time.Time {
	if t == nil {
		return time.Time{}
	}
	return t.UTC()
}

// TelemetrySwitches returns the run-time switches from rt_telemetry (port.TelemetryStore).
func (s *Store) TelemetrySwitches(ctx context.Context) ([]port.TelemetrySwitch, error) {
	cur, err := s.db.Collection("rt_telemetry").Find(ctx, bson.D{},
		options.Find().SetSort(bson.D{{Key: "key", Value: 1}, {Key: "tenant", Value: 1}, {Key: "context", Value: 1}, {Key: "method", Value: 1}}))
	if err != nil {
		return nil, err
	}
	var docs []switchDoc
	if err := cur.All(ctx, &docs); err != nil {
		return nil, err
	}
	out := make([]port.TelemetrySwitch, len(docs))
	for i, d := range docs {
		out[i] = port.TelemetrySwitch{Key: d.Key, Value: d.Value, Scope: d.scope(), Expires: expiry(d.Expires)}
	}
	return out, nil
}

// ChangeTelemetry sets or resets switches and writes the change to
// rt_telemetry_log in one transaction (port.TelemetryStore).
func (s *Store) ChangeTelemetry(ctx context.Context, c port.TelemetryChange) error {
	sess, err := s.client.StartSession()
	if err != nil {
		return err
	}
	defer sess.EndSession(ctx)
	sc := c.Scope
	doc := switchDoc{Key: c.Key, Tenant: string(sc.Tenant), Context: sc.Context, Method: sc.Method, Value: c.Value}
	if !c.Expires.IsZero() {
		exp := c.Expires.UTC()
		doc.Expires = &exp
	}
	_, err = sess.WithTransaction(ctx, func(ctx context.Context) (any, error) {
		coll := s.db.Collection("rt_telemetry")
		var err error
		switch {
		case c.Reset && c.Key == "":
			_, err = coll.DeleteMany(ctx, scopeFilter(sc))
		case c.Reset:
			_, err = coll.DeleteOne(ctx, bson.D{{Key: "_id", Value: switchID(c.Key, sc)}})
		default:
			_, err = coll.ReplaceOne(ctx, bson.D{{Key: "_id", Value: switchID(c.Key, sc)}}, doc, options.Replace().SetUpsert(true))
		}
		if err != nil {
			return nil, err
		}
		_, err = s.db.Collection("rt_telemetry_log").InsertOne(ctx, switchLogDoc{Switch: doc, At: c.At.UTC(), By: c.By, Old: c.Old,
			Reset: c.Reset, Seq: time.Now().UnixNano()})
		return nil, err
	})
	return err
}

// TelemetryLog returns the switches' journal (port.TelemetryStore).
func (s *Store) TelemetryLog(ctx context.Context) ([]port.TelemetryChange, error) {
	cur, err := s.db.Collection("rt_telemetry_log").Find(ctx, bson.D{}, options.Find().SetSort(bson.D{{Key: "at", Value: 1}, {Key: "seq", Value: 1}}))
	if err != nil {
		return nil, err
	}
	var docs []switchLogDoc
	if err := cur.All(ctx, &docs); err != nil {
		return nil, err
	}
	out := make([]port.TelemetryChange, len(docs))
	for i, d := range docs {
		sw := d.Switch
		out[i] = port.TelemetryChange{TelemetrySwitch: port.TelemetrySwitch{Key: sw.Key, Value: sw.Value, Scope: sw.scope(), Expires: expiry(sw.Expires)},
			Reset: d.Reset, Old: d.Old, By: d.By, At: d.At.UTC()}
	}
	return out, nil
}
