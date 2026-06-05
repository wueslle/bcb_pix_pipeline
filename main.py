import requests
import pandas as pd
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo
from fastapi import FastAPI, BackgroundTasks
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
        
        # Deleta o arquivo temporário local do container
        local_file_path.unlink()
    else:
        print(f"Nenhum dado retornado para o parâmetro: {database_param}")
    
    print("====== FIM DA EXTRAÇÃO ======")

@app.post("/trigger-pipeline")
def trigger_pipeline(payload: dict, background_tasks: BackgroundTasks):
    execution_date_str = payload.get("execution_date", datetime.today().strftime("%Y-%m-%d"))
    
    background_tasks.add_task(extract_pix, execution_date_str)
    return {"status": "Pipeline Pix em execução", "date_target": execution_date_str}

@app.get("/")
def health_check():
    return {"status": "healthy", "service": "BCB Pix Ingestion"}