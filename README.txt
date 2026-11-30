# Análisis Híbrido de Transacciones (HPC)

Implementación de una arquitectura paralela híbrida en Python que combina **memoria distribuida** a nivel macro (patrón *Scatter-Reduce* con `multiprocessing`) y **memoria compartida** a nivel micro (`threading` con sincronización atómica mediante `Lock`) para el análisis de 2,000,000 de transacciones financieras.

## Requisitos
* Python 3.8 o superior (solo utiliza librerías estándar: `multiprocessing`, `threading`, `time`, `random`).

## Cómo ejecutar
```bash
python analisis_hibrido.py