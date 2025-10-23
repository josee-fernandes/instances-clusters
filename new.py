# Este arquivo contém um programa que monitora mudanças nos parâmetros do RDS (banco de dados) da Amazon

# Importamos ferramentas que vamos precisar
import json  # Para trabalhar com dados estruturados
import boto3  # Para conversar com serviços da Amazon
import hashlib  # Para criar códigos únicos
import urllib3  # Para enviar mensagens pela internet
import os  # Para acessar variáveis do ambiente
from datetime import datetime, timezone  # Para trabalhar com datas e horários

# Criamos conexões com os serviços da Amazon
rds = boto3.client('rds')  # Para falar com o RDS (banco de dados)
s3 = boto3.client('s3')  # Para armazenar arquivos

# Pegamos as configurações do ambiente
S3_BUCKET = os.environ.get("S3_BUCKET_NAME")  # Nome do "balde" onde guardamos arquivos
S3_PREFIX_SNAPSHOT = os.environ.get("S3_PREFIX_SNAPSHOT")  # Pasta para fotos instantâneas
S3_PREFIX_HISTORY = os.environ.get("S3_PREFIX_HISTORY")  # Pasta para histórico
GOOGLE_CHAT_WEBHOOK_URL = os.environ.get("GOOGLE_CHAT_WEBHOOK_URL")  # Endereço para enviar mensagens

# Preparamos para enviar mensagens pela internet
http = urllib3.PoolManager()

# Função principal que é chamada quando o programa inicia
def lambda_handler(event, context):
    # Verifica que tipo de trabalho vamos fazer
    trigger_type = event.get('trigger', 'realtime')  # Pode ser em tempo real ou resumo semanal

    # Se for resumo semanal, faz isso
    if trigger_type == 'weekly_summary':
        send_weekly_summary()
    # Senão, verifica mudanças em tempo real
    else:
        # Listas para guardar grupos de parâmetros
        instance_groups = []
        cluster_groups = []

        # Preparamos para buscar os grupos de parâmetros página por página
        instance_paginator = rds.get_paginator('describe_db_parameter_groups')
        cluster_paginator = rds.get_paginator('describe_db_cluster_parameter_groups')

        # Busca grupos de parâmetros de instâncias RDS
        for page in instance_paginator.paginate():
            for group in page['DBParameterGroups']:
                instance_groups.append({
                    'Name': group['DBParameterGroupName'],
                    'Type': 'instance'
                })
        
        # Busca grupos de parâmetros de clusters RDS
        for page in cluster_paginator.paginate():
            for group in page['DBClusterParameterGroups']:
                cluster_groups.append({
                    'Name': group['DBClusterParameterGroupName'],
                    'Type': 'cluster'
                })

        # Verifica mudanças em cada tipo de grupo
        check_and_alert_changes(instance_groups)
        check_and_alert_changes(cluster_groups)

    # Avisa que terminou o trabalho
    return {'status': 'done'}

# Função que verifica mudanças e avisa quando encontra
def check_and_alert_changes(parameter_groups):
    # Para cada grupo encontrado, verifica mudanças
    for group in parameter_groups:
        group_name = group['Name']
        group_type = group['Type']

        # Pula grupos padrão, pois não queremos monitorá-los
        if group_name.startswith('default'):
            continue  # Ignora grupos default

        # Dicionário para guardar os parâmetros atuais
        parameters = {}
        marker = None

        # Busca todos os parâmetros do grupo, página por página
        while True:
            # Dependendo do tipo, usa um comando diferente
            if group_type == 'instance':
                resp = rds.describe_db_parameters(DBParameterGroupName=group_name, Marker=marker or '', MaxRecords=100)
            else:
                resp = rds.describe_db_cluster_parameters(DBClusterParameterGroupName=group_name, Marker=marker or '', MaxRecords=100)

            # Guarda os parâmetros encontrados
            for param in resp['Parameters']:
                if 'ParameterValue' in param:
                    parameters[param['ParameterName']] = param['ParameterValue']
            
            # Verifica se tem mais páginas para buscar
            marker = resp.get('Marker')
            if not marker:
                break
        
        # Onde vamos guardar a "foto" atual dos parâmetros
        s3_snapshot_key = f"parameter_group_snapshots/{group_name}.json"
        
        # Tenta buscar os parâmetros antigos para comparar
        try:
            old_obj = s3.get_object(Bucket=S3_BUCKET, Key=s3_snapshot_key)
            old_data = json.loads(old_obj['Body'].read())
            old_parameters = old_data.get('parameters', {})
        except s3.exceptions.NoSuchKey:
            # Se não encontrar nada, começa com lista vazia
            old_parameters = {}

        # Compara os parâmetros antigos com os novos para encontrar mudanças
        modified, added, removed = detect_changes(old_parameters, parameters)

        # Se encontrou qualquer mudança, guarda e avisa
        if modified or added or removed:
            # Marca a hora exata da mudança
            timestamp = datetime.now(timezone.utc).strftime('%Y-%m-%dT%H-%M-%S')
            s3_history_key = f"history/{group_name}/{timestamp}.json"

            # Prepara os detalhes da mudança para guardar
            history_entry = {
                'timestamp': timestamp,
                'parameter_group': group_name,
                'modified': modified,
                'added': added,
                'removed': removed
            }

            # Guarda o histórico da mudança
            s3.put_object(
                Bucket=S3_BUCKET,
                Key=s3_history_key,
                Body=json.dumps(history_entry)
            )

            # Atualiza a "foto" atual dos parâmetros
            s3.put_object(
                Bucket=S3_BUCKET,
                Key=s3_snapshot_key,
                Body=json.dumps({'parameters': parameters})
            )

            # Cria uma mensagem bonita para enviar
            message_card = build_google_chat_card(group_name, modified, added, removed)
            # Envia a mensagem para o Google Chat
            send_to_google_chat(message_card)

# Função que encontra as diferenças entre parâmetros antigos e novos
def detect_changes(old_parameters, new_parameters):
    # Listas para guardar cada tipo de mudança
    modified = []  # Parâmetros que mudaram de valor
    added = []     # Parâmetros novos
    removed = []   # Parâmetros que foram removidos

    # Pega as listas de nomes dos parâmetros antigos e novos
    old_keys = set(old_parameters.keys())
    new_keys = set(new_parameters.keys())

    # Encontra parâmetros que existem em ambos, mas com valores diferentes
    for param_name in old_keys & new_keys:
        if old_parameters[param_name] != new_parameters[param_name]:
            modified.append((param_name, old_parameters[param_name], new_parameters[param_name]))

    # Encontra parâmetros que são novos
    for param_name in new_keys - old_keys:
        added.append((param_name, new_parameters[param_name]))

    # Encontra parâmetros que foram removidos
    for param_name in old_keys - new_keys:
        removed.append((param_name, old_parameters[param_name]))

    # Retorna todas as mudanças encontradas
    return modified, added, removed

# Função que cria uma mensagem bonita para o Google Chat
def build_google_chat_card(group_name, modified, added, removed):
    # Lista para guardar as seções da mensagem
    sections = []

    # Se tem parâmetros que mudaram, cria uma seção para eles
    if modified:
        sections.append({
            "header": "Parâmetros Alterados",
            "widgets": [{
                "textParagraph": {
                    "text": "".join(
                        f"<b>{param}</b>: <font color=\"#FF0000\">{old}</font> ➔ <font color=\"#00AA00\">{new}</font><br>"
                        for param, old, new in modified
                    )
                }
            }]
        })

    # Se tem parâmetros novos, cria uma seção para eles
    if added:
        sections.append({
            "header": "Parâmetros Novos",
            "widgets": [{
                "textParagraph": {
                    "text": "".join(
                        f"<b>{param}</b>: <font color=\"#00AA00\">{value}</font><br>"
                        for param, value in added
                    )
                }
            }]
        })

    # Se tem parâmetros removidos, cria uma seção para eles
    if removed:
        sections.append({
            "header": "Parâmetros Removidos",
            "widgets": [{
                "textParagraph": {
                    "text": "".join(
                        f"<b>{param}</b>: <font color=\"#FF0000\">{value}</font><br>"
                        for param, value in removed
                    )
                }
            }]
        })

    # Monta o cartão completo com todas as seções
    card = {
        "cards": [{
            "header": {
                "title": f"Alterações no Parameter Group: {group_name}",
                "subtitle": "Monitoramento automático de parâmetros RDS"
            },
            "sections": sections
        }]
    }
    # Retorna o cartão pronto
    return card

# Função que envia a mensagem para o Google Chat
def send_to_google_chat(card_message):
    # Prepara a mensagem para enviar pela internet
    payload = json.dumps(card_message).encode('utf-8')
    # Envia a mensagem
    resp = http.request(
        'POST',
        GOOGLE_CHAT_WEBHOOK_URL,
        body=payload,
        headers={'Content-Type': 'application/json'}
    )
    # Se deu algum problema, avisa
    if resp.status != 200:
        raise Exception(f"Erro ao enviar para Google Chat: {resp.status}, {resp.data.decode()}")

# Função que envia um resumo semanal das mudanças
def send_weekly_summary():
    # Pasta onde estão guardados os históricos
    prefix = "history/"
    # Calcula o momento exato de 7 dias atrás
    seven_days_ago = datetime.now(timezone.utc).timestamp() - 7 * 24 * 3600
    # Lista para guardar as mudanças encontradas
    changes = []

    # Busca todos os arquivos de histórico
    paginator = s3.get_paginator('list_objects_v2')
    for page in paginator.paginate(Bucket=S3_BUCKET, Prefix=prefix):
        for obj in page.get('Contents', []):
            key = obj['Key']
            # Se é um arquivo JSON (de histórico)
            if key.endswith('.json'):
                # Verifica quando foi modificado pela última vez
                obj_metadata = s3.head_object(Bucket=S3_BUCKET, Key=key)
                last_modified = obj_metadata['LastModified'].timestamp()
                # Se foi nos últimos 7 dias, adiciona à lista
                if last_modified >= seven_days_ago:
                    changes.append(key)

    # Se não encontrou mudanças, termina aqui
    if not changes:
        return

    # Organiza as mudanças em ordem
    changes.sort()
    # Prepara o texto do resumo
    text_lines = [f"*Resumo Semanal de Alterações nos Parameter Groups:*"]
    # Para cada mudança, adiciona uma linha ao resumo
    for change in changes:
        group_name = change.split('/')[1]
        timestamp = change.split('/')[-1].replace('.json', '').replace('T', ' ').replace('-', ':', 2)
        text_lines.append(f"- {group_name} em {timestamp}")

    # Cria o cartão com o resumo
    card = {
        "cards": [{
            "header": {
                "title": "Resumo Semanal - Alterações de Parameter Groups",
                "subtitle": "Mudanças registradas nos últimos 7 dias"
            },
            "sections": [{
                "widgets": [{
                    "textParagraph": {
                        "text": "\n".join(text_lines)
                    }
                }]
            }]
        }]
    }

    # Envia o resumo para o Google Chat
    send_to_google_chat(card)