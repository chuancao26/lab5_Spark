import boto3
import json
import time

REGION = 'us-east-1'
KEY_NAME = 'vockey'

# Configuraciones de roles para entornos Vocareum / AWS Academy
JOB_FLOW_ROLE = 'LabInstanceProfile' 
SERVICE_ROLE = 'LabRole'

# Nombre del bucket actualizado a tu requerimiento
NOMBRE_BUCKET = 'lab05-spark'

def crear_cluster_y_guardar_ips():
    print("1. Iniciando la creacion del cluster EMR...")
    emr_client = boto3.client('emr', region_name=REGION)

    try:
        # Lanzar la solicitud de aprovisionamiento del cluster
        response = emr_client.run_job_flow(
            Name='Cluster-Hadoop-Hive-Spark-Vocareum', # Se actualizo el nombre para reflejar Spark
            ReleaseLabel='emr-6.15.0', 
            LogUri=f's3://{NOMBRE_BUCKET}/emr-logs/', 
            Applications=[
                {'Name': 'Hadoop'},
                {'Name': 'Hive'},
                {'Name': 'Spark'} # Spark agregado exitosamente
            ],
            Instances={
                'InstanceGroups': [
                    {
                        'Name': 'Master node',
                        'Market': 'ON_DEMAND',
                        'InstanceRole': 'MASTER',
                        'InstanceType': 'm4.large',
                        'InstanceCount': 1,
                    },
                    {
                        'Name': 'Core nodes',
                        'Market': 'ON_DEMAND',
                        'InstanceRole': 'CORE',
                        'InstanceType': 'm4.large',
                        'InstanceCount': 5, 
                    }
                ],
                'Ec2KeyName': KEY_NAME,
                'KeepJobFlowAliveWhenNoSteps': True, 
                'TerminationProtected': False,
            },
            VisibleToAllUsers=True,
            JobFlowRole=JOB_FLOW_ROLE, 
            ServiceRole=SERVICE_ROLE,  
        )

        cluster_id = response['JobFlowId']
        print(f"Cluster solicitado con exito. ID asignado: {cluster_id}")
        print("\n2. Esperando a que AWS asigne las direcciones IP a las instancias...")

        cluster_ips = {'master': {}, 'esclavos': []}
        
        # Bucle de monitoreo para capturar las IPs tan pronto como existan
        while True:
            # Consultar el estado actual de las instancias del cluster
            master_response = emr_client.list_instances(ClusterId=cluster_id, InstanceGroupTypes=['MASTER'])
            core_response = emr_client.list_instances(ClusterId=cluster_id, InstanceGroupTypes=['CORE'])
            
            master_instances = master_response.get('Instances', [])
            core_instances = core_response.get('Instances', [])
            
            # Filtrar solo aquellas que ya tienen asignada una IP publica
            master_listas = [inst for inst in master_instances if 'PublicIpAddress' in inst]
            core_listas = [inst for inst in core_instances if 'PublicIpAddress' in inst]
            
            # Buscamos un total de 1 Master y 5 Cores listos con red
            if len(master_listas) == 1 and len(core_listas) == 5:
                print("\nDirecciones de red detectadas.")
                
                # Estructurar datos del nodo Master
                inst_m = master_listas[0]
                cluster_ips['master'] = {
                    'id': inst_m.get('Ec2InstanceId'),
                    'ip_publica': inst_m.get('PublicIpAddress'),
                    'ip_privada': inst_m.get('PrivateIpAddress')
                }
                print(f"[MASTER]  IP Publica: {cluster_ips['master']['ip_publica']} | IP Privada: {cluster_ips['master']['ip_privada']}")
                
                # Estructurar datos de los nodos Esclavos
                for i, inst_c in enumerate(core_listas):
                    datos_esclavo = {
                        'id': inst_c.get('Ec2InstanceId'),
                        'ip_publica': inst_c.get('PublicIpAddress'),
                        'ip_privada': inst_c.get('PrivateIpAddress')
                    }
                    cluster_ips['esclavos'].append(datos_esclavo)
                    print(f"[ESCLAVO-{i+1}] IP Publica: {datos_esclavo['ip_publica']} | IP Privada: {datos_esclavo['ip_privada']}")
                
                break
            else:
                # Imprimir un indicador visual de progreso y esperar antes de volver a consultar
                print(".", end="", flush=True)
                time.sleep(15)

        # 3. Guardar la informacion consolidada en el archivo JSON
        with open('cluster_ips.json', 'w') as f:
            json.dump(cluster_ips, f, indent=4)
            
        print("\nEstructura completada.")
        print("Las IPs se han guardado exitosamente en 'cluster_ips.json'.")

    except Exception as e:
        print(f"\nOcurrio un error durante la ejecucion: {e}")

if __name__ == '__main__':
    crear_cluster_y_guardar_ips()
