import requests
import pandas as pd
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo
from fastapi import FastAPI, BackgroundTasks, Body
from dateutil.relativedelta import relativedelta
from google.cloud import storage

app = FastAPI()

def extract_pix(execution_date_str):
    
    dir_path = Path(f"/tmp/data/{datetime.today().date()}")
    dir_path.mkdir(parents=True, exist_ok=True)

    dt = datetime.strptime(execution_date_str, "%Y-%m-%d")
    database_param = dt.strftime("%Y%m")
    
    url = "https://olinda.bcb.gov.br/olinda/servico/Pix_DadosAbertos/versao/v1/odata/EstatisticasTransacoesPix(Database=@Database)"
    params = {
        "@Database": f"'{database_param}'",
        "$top": "100000",
        "$format": "json"
    }
    
    response = requests.get(url, params=params)
    response.raise_for_status()
    data = response.json()
    
    if "value" in data and len(data["value"]) > 0:
        df = pd.DataFrame(data['value'])
        df["_sequence"] = datetime.now(ZoneInfo("America/Sao_Paulo"))
        df["reference_month"] = database_param
        
        local_file_path = dir_path / "raw_data.parquet"
        df.to_parquet(local_file_path, index=False)
        print(f"Arquivo local gerado com sucesso em: {local_file_path}")
        
        client = storage.Client()
        bucket_name = "bcb-pix-raw-pipeline" 
        bucket = client.bucket(bucket_name)
        
      
        blob_path = f"landing_zone/transactions/load_date={datetime.today().date()}/raw_data_{database_param}.parquet"
        blob = bucket.blob(blob_path)
        
        blob.upload_from_filename(str(local_file_path))
        print(f"Upload concluído para o GCS: gs://{bucket_name}/{blob_path}")
        
        local_file_path.unlink()
    else:
        print(f"Nenhum dado retornado para o parâmetro: {database_param}")
    

@app.post("/trigger-pipeline")
@app.post("/trigger-pipeline")
def trigger_pipeline(background_tasks: BackgroundTasks, payload: dict = Body(default={})):
    if "execution_date" in payload and payload["execution_date"] != "":
        execution_date_str = payload["execution_date"]
        print(f"Data recebida via payload: {execution_date_str}")
        
    elif "execution_date_str" in payload and payload["execution_date_str"] != "":
        execution_date_str = payload["execution_date_str"]
        print(f"Data recebida via payload (str): {execution_date_str}")
        
    else:
        hoje = datetime.today()
        mes_anterior = hoje - relativedelta(months=1)
        execution_date_str = mes_anterior.strftime("%Y-%m-01")
        print(f"Nenhuma data enviada. Calculado automaticamente o mês anterior: {execution_date_str}")
    
    background_tasks.add_task(extract_pix, execution_date_str)
    
    return {
        "status": "Pipeline Pix em execução", 
        "date_target": execution_date_str,
        "mode": "automatic" if "execution_date" not in payload else "manual"
    }

@app.get("/")
def health_check():
    return {"status": "healthy", "service": "BCB Pix Ingestion"}