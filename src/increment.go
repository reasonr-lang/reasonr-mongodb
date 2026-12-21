package mongodb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/reasonr-lang/reasonr-engine/port"
)

// increment writes a blind write (compiler plan 0032): a new row as it is,
// with version 1; an existing one gets the increments added to its state
// and key fields and its version + 1. The state is JSON text, which no
// update operator reads, so the sum is made here over the document the
// transaction read; a concurrent write of the document is a write conflict
// the driver's transaction retries, so the counter's writers do not fail.
func (c *committer) increment(ctx context.Context, w *port.RowWrite) error {
	t, r := w.Table, w.Row
	doc, err := document(c.tenant, t, r, 1)
	if err != nil {
		return err
	}
	coll := c.coll(collName(t))
	var cur bson.Raw
	err = coll.FindOne(ctx, bson.D{{Key: "_id", Value: doc[0].Value}}).Decode(&cur)
	if errors.Is(err, mongo.ErrNoDocuments) {
		if _, err := coll.InsertOne(ctx, doc); err != nil {
			return unique(err, t)
		}
		return nil
	}
	if err != nil {
		return err
	}
	version, _ := cur.Lookup("version").AsInt64OK()
	state, err := addState([]byte(cur.Lookup("state").StringValue()), w.Increments)
	if err != nil {
		return fmt.Errorf("mongodb: the increments of %s: %w", t.Type, err)
	}
	set := bson.D{{Key: "version", Value: version + 1}, {Key: "state", Value: string(state.text)}}
	for _, inc := range w.Increments {
		if inc.Column == "" {
			continue
		}
		v, err := value(inc.Kind, state.sums[inc.Field])
		if err != nil {
			return err
		}
		set = append(set, bson.E{Key: inc.Column, Value: v})
	}
	res, err := coll.UpdateOne(ctx, bson.D{{Key: "_id", Value: doc[0].Value}, {Key: "version", Value: version}}, bson.D{{Key: "$set", Value: set}})
	if err != nil {
		return unique(err, t)
	}
	if res.MatchedCount == 0 {
		return port.ErrConflict
	}
	return nil
}

// ensure writes a row with version 1 if there is none; an existing one is
// left as it is (port.RowWrite.Ensure).
func (c *committer) ensure(ctx context.Context, w *port.RowWrite) error {
	doc, err := document(c.tenant, w.Table, w.Row, 1)
	if err != nil {
		return err
	}
	_, err = c.coll(collName(w.Table)).UpdateOne(ctx, bson.D{{Key: "_id", Value: doc[0].Value}},
		bson.D{{Key: "$setOnInsert", Value: doc[1:]}}, options.UpdateOne().SetUpsert(true))
	if err != nil {
		return unique(err, w.Table)
	}
	return nil
}

// summed is a state with its increments added and the sums by field.
type summed struct {
	text []byte
	sums map[string]port.Scalar
}

// addState adds the increments to the fields of a state's JSON object,
// keeping the order of its fields.
func addState(state []byte, incs []port.Increment) (summed, error) {
	out := summed{sums: map[string]port.Scalar{}}
	dec := json.NewDecoder(bytes.NewReader(state))
	dec.UseNumber()
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		return out, errors.New("the state is not an object")
	}
	byField := map[string]*port.Increment{}
	for i := range incs {
		byField[incs[i].Field] = &incs[i]
	}
	var b bytes.Buffer
	b.WriteByte('{')
	seen := map[string]bool{}
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return out, err
		}
		name, _ := tok.(string)
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			return out, err
		}
		if inc := byField[name]; inc != nil {
			seen[name] = true
			sum, err := add(raw, inc)
			if err != nil {
				return out, fmt.Errorf("%s: %w", name, err)
			}
			raw, out.sums[name] = sum.json, sum.scalar
		}
		if b.Len() > 1 {
			b.WriteByte(',')
		}
		key, _ := json.Marshal(name)
		b.Write(key)
		b.WriteByte(':')
		b.Write(raw)
	}
	for _, inc := range incs {
		if !seen[inc.Field] {
			// A field the stored state lacks (added by a migration) starts at zero.
			sum, err := add(nil, &inc)
			if err != nil {
				return out, err
			}
			out.sums[inc.Field] = sum.scalar
			key, _ := json.Marshal(inc.Field)
			if b.Len() > 1 {
				b.WriteByte(',')
			}
			b.Write(key)
			b.WriteByte(':')
			b.Write(sum.json)
		}
	}
	b.WriteByte('}')
	out.text = b.Bytes()
	return out, nil
}

type sum struct {
	json   []byte
	scalar port.Scalar
}

// add adds an increment to a field's JSON value (none — zero).
func add(raw json.RawMessage, inc *port.Increment) (sum, error) {
	none := len(raw) == 0 || string(raw) == "null"
	switch inc.Kind {
	case port.ColInt:
		var cur int64
		if !none {
			n, err := strconv.ParseInt(string(raw), 10, 64)
			if err != nil {
				return sum{}, err
			}
			cur = n
		}
		d, _ := inc.Delta.(int64)
		s := cur + d
		if (d > 0 && s < cur) || (d < 0 && s > cur) || inc.Small && (s > math.MaxInt32 || s < math.MinInt32) {
			return sum{}, errors.New("the sum overflows")
		}
		return sum{json: strconv.AppendInt(nil, s, 10), scalar: s}, nil
	case port.ColFloat:
		var cur float64
		if !none {
			f, err := strconv.ParseFloat(string(raw), 64)
			if err != nil {
				return sum{}, err
			}
			cur = f
		}
		d, _ := inc.Delta.(float64)
		s := cur + d
		return sum{json: strconv.AppendFloat(nil, s, 'g', -1, 64), scalar: s}, nil
	case port.ColNumeric:
		cur := "0"
		if !none {
			if err := json.Unmarshal(raw, &cur); err != nil {
				return sum{}, err
			}
		}
		d, _ := inc.Delta.(string)
		s, err := addDecimal(cur, d)
		if err != nil {
			return sum{}, err
		}
		text, _ := json.Marshal(s)
		return sum{json: text, scalar: s}, nil
	}
	return sum{}, fmt.Errorf("an increment of a column of kind %d", inc.Kind)
}

// addDecimal adds two decimals exactly, in the canonical form: no
// trailing zeros of the fraction.
func addDecimal(a, b string) (string, error) {
	x, ok := new(big.Rat).SetString(a)
	if !ok {
		return "", fmt.Errorf("decimal %q", a)
	}
	y, ok := new(big.Rat).SetString(b)
	if !ok {
		return "", fmt.Errorf("decimal %q", b)
	}
	scale := max(fraction(a), fraction(b))
	s := new(big.Rat).Add(x, y).FloatString(scale)
	if strings.Contains(s, ".") {
		s = strings.TrimRight(strings.TrimRight(s, "0"), ".")
	}
	if s == "-0" {
		s = "0"
	}
	return s, nil
}

func fraction(s string) int {
	if i := strings.IndexByte(s, '.'); i >= 0 {
		return len(s) - i - 1
	}
	return 0
}
