import multiprocessing as mp
import threading
import time
import random

# Configuración del dataset simulado (2 millones de transacciones)
NUM_TRANSACCIONES = 2_000_000
NUM_NODOS = 4       # Nivel Macro (Procesos distribuidos)
HILOS_POR_NODO = 4  # Nivel Micro (Hilos compartidos por nodo)

def generar_dataset(n):
    random.seed(42) # Semilla fija para garantizar reproducibilidad
    # Cada transacción es un monto entre 10.0 y 500.0
    return [round(random.uniform(10.0, 500.0), 2) for _ in range(n)]

# --- ESCENARIO 1: EJECUCIÓN SECUENCIAL PURA ---
def procesar_secuencial(datos):
    total = 0.0
    fraudes = 0
    for monto in datos:
        # Cálculo matemático simulando análisis de riesgo
        calculo = (monto * 1.16) ** 0.5
        total += monto
        if monto > 450.0 and calculo > 22.0:
            fraudes += 1
    return round(total, 2), fraudes

# --- NIVEL MICRO: WORKER CON MEMORIA COMPARTIDA Y LOCKS ---
def worker_hilo(sub_fragmento, resultado_nodo, lock):
    # Acumulación local en el hilo para NO generar cuello de botella con el Lock
    suma_local = 0.0
    fraudes_local = 0
    for monto in sub_fragmento:
        calculo = (monto * 1.16) ** 0.5
        suma_local += monto
        if monto > 450.0 and calculo > 22.0:
            fraudes_local += 1
            
    # Sección crítica: bloqueo atómico solo al consolidar el resultado del hilo
    with lock:
        resultado_nodo["total"] += suma_local
        resultado_nodo["fraudes"] += fraudes_local

# --- NIVEL MACRO: NODO DISTRIBUIDO ---
def nodo_distribuido(fragmento_nodo, usar_hilos=True):
    if not usar_hilos:
        # Escenario 2: Distribuido básico (1 solo hilo por nodo)
        return procesar_secuencial(fragmento_nodo)
    
    # Escenario 3: Híbrido (divide el fragmento del nodo entre sus hilos)
    resultado_nodo = {"total": 0.0, "fraudes": 0}
    lock = threading.Lock()
    hilos = []
    tam_hilo = len(fragmento_nodo) // HILOS_POR_NODO
    
    for i in range(HILOS_POR_NODO):
        inicio = i * tam_hilo
        fin = len(fragmento_nodo) if i == HILOS_POR_NODO - 1 else (i + 1) * tam_hilo
        t = threading.Thread(
            target=worker_hilo, 
            args=(fragmento_nodo[inicio:fin], resultado_nodo, lock)
        )
        hilos.append(t)
        t.start()
        
    for t in hilos:
        t.join()
        
    return round(resultado_nodo["total"], 2), resultado_nodo["fraudes"]

# --- ORQUESTADOR PRINCIPAL (SCATTER - REDUCE) ---
def ejecutar_orquestador(datos, usar_hilos=True):
    # 1. SCATTER: Dividir dataset en chunks para cada nodo
    tam_nodo = len(datos) // NUM_NODOS
    chunks = [
        datos[i * tam_nodo : (len(datos) if i == NUM_NODOS - 1 else (i + 1) * tam_nodo)]
        for i in range(NUM_NODOS)
    ]
    
    # Paso de mensajes mediante Pool de procesos
    with mp.Pool(processes=NUM_NODOS) as pool:
        resultados_parciales = pool.starmap(
            nodo_distribuido, 
            [(chunk, usar_hilos) for chunk in chunks]
        )
        
    # 2. REDUCE: Consolidar resultados parciales en el Orquestador
    total_global = round(sum(r[0] for r in resultados_parciales), 2)
    fraudes_global = sum(r[1] for r in resultados_parciales)
    return total_global, fraudes_global

if __name__ == "__main__":
    print(f"Generando {NUM_TRANSACCIONES:,} transacciones...")
    dataset = generar_dataset(NUM_TRANSACCIONES)
    
    # 1. Secuencial
    t0 = time.perf_counter()
    res_sec = procesar_secuencial(dataset)
    t_sec = time.perf_counter() - t0
    
    # 2. Distribuido Básico
    t0 = time.perf_counter()
    res_dist = ejecutar_orquestador(dataset, usar_hilos=False)
    t_dist = time.perf_counter() - t0
    
    # 3. Híbrido (Procesos + Hilos + Locks)
    t0 = time.perf_counter()
    res_hib = ejecutar_orquestador(dataset, usar_hilos=True)
    t_hib = time.perf_counter() - t0
    
    # Verificación de Correctness (Consistencia matemática)
    assert res_sec == res_dist == res_hib, "¡Error de sincronización! Los resultados no coinciden."
    
    print("\n--- VALIDACIÓN DE CORRECTNESS (SIN CONDICIONES DE CARRERA) ---")
    print(f"Secuencial : Total=${res_sec[0]:,.2f} | Alertas={res_sec[1]}")
    print(f"Distribuido: Total=${res_dist[0]:,.2f} | Alertas={res_dist[1]}")
    print(f"Híbrido    : Total=${res_hib[0]:,.2f} | Alertas={res_hib[1]}")
    
    print("\n--- MATRIZ DE RENDIMIENTO (BENCHMARKING) ---")
    print(f"{'Escenario':<28} | {'Tiempo (s)':<12} | {'Speedup':<10}")
    print("-" * 56)
    print(f"{'1. Secuencial Puro':<28} | {t_sec:<12.4f} | {'1.00x':<10}")
    print(f"{'2. Distribuido Básico':<28} | {t_dist:<12.4f} | {t_sec/t_dist:<9.2f}x")
    print(f"{'3. Híbrido (Macro + Micro)':<28} | {t_hib:<12.4f} | {t_sec/t_hib:<9.2f}x")