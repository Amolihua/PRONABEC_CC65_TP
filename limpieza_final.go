package main

import (
	"encoding/csv"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"time"
)

func workerLimpieza(id int, jobs <-chan []string, results chan<- []string, wg *sync.WaitGroup) {
	defer wg.Done()

	for fila := range jobs {
		// Eliminación Quirúrgica: Si no hay ID o Gestión, descartamos la fila completa
		if strings.TrimSpace(fila[0]) == "" || strings.TrimSpace(fila[8]) == "" {
			continue
		}

		// Imputación Inteligente: Rellenamos vacíos con valores por defecto
		if strings.TrimSpace(fila[1]) == "" {
			fila[1] = "CONVOCATORIA NO ESPECIFICADA" // Nombre Convocatoria
		}
		if strings.TrimSpace(fila[7]) == "" {
			fila[7] = "APLICA A TODAS / GENERICA" // Carrera
		}

		results <- fila // Enviamos la fila limpia y curada al escritor
	}
}

func main() {
	tiempoInicio := time.Now()
	fmt.Printf("\n🧹 Iniciando Limpieza Final Concurrente...\n")

	in, _ := os.Open("Becas_1M_Limpio.csv") // Apertura directa sin verificación (Tu regla)
	defer in.Close()
	lector := csv.NewReader(in)
	lector.FieldsPerRecord = -1

	out, _ := os.Create("Becas_1M_Definitivo.csv") // Creación directa sin verificación
	defer out.Close()
	out.WriteString("\xEF\xBB\xBF") // BOM para Excel
	escritor := csv.NewWriter(out)

	// Leemos y escribimos las cabeceras directamente
	cabeceras, _ := lector.Read()
	escritor.Write(cabeceras)

	jobs := make(chan []string, 5000)
	results := make(chan []string, 5000)

	var wgWorkers sync.WaitGroup
	var wgWriter sync.WaitGroup

	// Hilo Único Escritor (Fan-In)
	wgWriter.Add(1)
	go func() {
		defer wgWriter.Done()
		filasEscritas := 0
		for filaLimpia := range results {
			escritor.Write(filaLimpia)
			filasEscritas++
		}
		escritor.Flush()
		fmt.Printf("💾 Guardado exitoso: %d registros impecables.\n", filasEscritas)
	}()

	// Pool de Workers (Fan-Out)
	numWorkers := 12
	for w := 1; w <= numWorkers; w++ {
		wgWorkers.Add(1)
		go workerLimpieza(w, jobs, results, &wgWorkers)
	}

	// Productor (Lector)
	for {
		fila, err := lector.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			continue
		}
		jobs <- fila
	}
	close(jobs)

	wgWorkers.Wait()
	close(results)

	wgWriter.Wait()
	fmt.Printf("✨ LIMPIEZA FINALIZADA en %s ✨\n\n", time.Since(tiempoInicio))
}
