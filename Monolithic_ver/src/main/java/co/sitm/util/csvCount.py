import csv

def contar_lineid(archivo_csv, lineid_buscado):
    contador = 0

    with open(archivo_csv, 'r', newline='', encoding='utf-8') as csvfile:
        lector = csv.reader(csvfile)

        for fila in lector:

            if len(fila) > 7:

                if fila[7].strip() == str(lineid_buscado):
                    contador += 1

    return contador

archivo = r'D:\FP RING\sitm-mio\datagrams-MiniPilot\datagrams-MiniPilot.csv'

lineid = ['661', '547', '-1', '8', '243','999']

for number in lineid:
    cantidad = contar_lineid(archivo, number)
    print(f"El lineId {number} aparece {cantidad} veces")
