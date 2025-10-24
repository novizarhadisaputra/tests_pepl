package main

import (
	"context"
	"fmt"
	"log"
	"math/rand"

	"github.com/qdrant/go-client/qdrant"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// helper bikin PointId dari angka
func pointID(num uint64) *qdrant.PointId {
	return &qdrant.PointId{
		PointIdOptions: &qdrant.PointId_Num{
			Num: num,
		},
	}
}

// helper bikin payload {"title": "<string>"} sesuai tipe qdrant.Value
func payloadTitle(t string) map[string]*qdrant.Value {
	return map[string]*qdrant.Value{
		"title": {
			Kind: &qdrant.Value_StringValue{
				StringValue: t,
			},
		},
	}
}

// ambil string "title" dari map[string]*qdrant.Value
func getTitleFromPayload(p map[string]*qdrant.Value) string {
	if v, ok := p["title"]; ok {
		if s, ok2 := v.Kind.(*qdrant.Value_StringValue); ok2 {
			return s.StringValue
		}
	}
	return ""
}

func main() {
	ctx := context.Background()

	// konek ke Qdrant gRPC
	conn, err := grpc.Dial(
		"localhost:6334",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	col := qdrant.NewCollectionsClient(conn)
	pts := qdrant.NewPointsClient(conn)

	// 1. Buat / recreate collection "articles" berdimensi 4 (cosine)
	_, _ = col.Delete(ctx, &qdrant.DeleteCollection{
		CollectionName: "articles",
	})

	_, err = col.Create(ctx, &qdrant.CreateCollection{
		CollectionName: "articles",
		VectorsConfig: &qdrant.VectorsConfig{
			Config: &qdrant.VectorsConfig_Params{
				Params: &qdrant.VectorParams{
					Size:     4,
					Distance: qdrant.Distance_Cosine,
				},
			},
		},
	})
	if err != nil {
		log.Fatal("create collection:", err)
	}

	// 2. Upsert 3 artikel awal
	points := []*qdrant.PointStruct{
		{
			Id: pointID(1),
			Vectors: &qdrant.Vectors{
				VectorsOptions: &qdrant.Vectors_Vector{
					Vector: &qdrant.Vector{
						Data: []float32{0.11, 0.21, 0.29, 0.41},
					},
				},
			},
			Payload: payloadTitle("Go Concurrency Tips"),
		},
		{
			Id: pointID(2),
			Vectors: &qdrant.Vectors{
				VectorsOptions: &qdrant.Vectors_Vector{
					Vector: &qdrant.Vector{
						Data: []float32{0.95, 0.12, 0.05, 0.02},
					},
				},
			},
			Payload: payloadTitle("Understanding Redis"),
		},
		{
			Id: pointID(3),
			Vectors: &qdrant.Vectors{
				VectorsOptions: &qdrant.Vectors_Vector{
					Vector: &qdrant.Vector{
						Data: []float32{0.10, 0.20, 0.30, 0.40},
					},
				},
			},
			Payload: payloadTitle("Vector DB Basics"),
		},
	}

	if _, err := pts.Upsert(ctx, &qdrant.UpsertPoints{
		CollectionName: "articles",
		Points:         points,
	}); err != nil {
		log.Fatal("upsert:", err)
	}

	// 3. Search pakai query vector [0.1,0.2,0.3,0.4], limit=1
	searchRes, err := pts.Search(ctx, &qdrant.SearchPoints{
		CollectionName: "articles",
		Vector:         []float32{0.1, 0.2, 0.3, 0.4},
		Limit:          1,
		WithPayload: &qdrant.WithPayloadSelector{
			SelectorOptions: &qdrant.WithPayloadSelector_Enable{
				Enable: true,
			},
		},
	})
	if err != nil {
		log.Fatal("search:", err)
	}

	if len(searchRes.Result) > 0 {
		best := searchRes.Result[0]
		fmt.Println("Most similar:", getTitleFromPayload(best.Payload))
	}

	// 4. BulkInsert 1000 vector dim=128, batch=100 (concurrent)
	N := 1000
	vecDim := 128

	// siapkan data dummy
	vectors := make([][]float32, N)
	payloads := make([]map[string]*qdrant.Value, N)

	for i := 0; i < N; i++ {
		v := make([]float32, vecDim)
		for j := 0; j < vecDim; j++ {
			v[j] = rand.Float32()
		}
		vectors[i] = v
		payloads[i] = payloadTitle(fmt.Sprintf("doc-%04d", i))
	}

	if err := BulkInsert(ctx, pts, "articles", vectors, payloads, 100); err != nil {
		log.Fatal("bulk insert:", err)
	}

	fmt.Println("Bulk insert completed")
}

// BulkInsert:
// - vectors[i] panjang 128
// - payloads[i] map[string]*qdrant.Value
// - insert per batchSize
// - jalan paralel pakai errgroup
// - kalau ada 1 batch error → return error
func BulkInsert(
	ctx context.Context,
	pts qdrant.PointsClient,
	collection string,
	vectors [][]float32,
	payloads []map[string]*qdrant.Value,
	batchSize int,
) error {
	if len(vectors) != len(payloads) {
		return fmt.Errorf("vectors and payloads length mismatch")
	}

	n := len(vectors)
	g, ctx := errgroup.WithContext(ctx)

	for start := 0; start < n; start += batchSize {
		start := start // rebinding biar aman di goroutine
		end := start + batchSize
		if end > n {
			end = n
		}

		g.Go(func() error {
			points := make([]*qdrant.PointStruct, 0, end-start)

			for i := start; i < end; i++ {
				points = append(points, &qdrant.PointStruct{
					Id: pointID(uint64(10000 + i)),
					Vectors: &qdrant.Vectors{
						VectorsOptions: &qdrant.Vectors_Vector{
							Vector: &qdrant.Vector{
								Data: vectors[i],
							},
						},
					},
					Payload: payloads[i],
				})
			}

			_, err := pts.Upsert(ctx, &qdrant.UpsertPoints{
				CollectionName: collection,
				Points:         points,
			})
			return err
		})
	}

	return g.Wait()
}
