import os
from http import client

import numpy as np
import pandas as pd
import streamlit as st
from dotenv import load_dotenv
from langchain.chat_models import ChatOpenAI
from langchain.chains import LLMChain

EMBEDDIGINGS_MODEL = "text-embedding-3-large"
CHAT_MODEL = "gpt-4o"
NEW_SALES_REVIEW = "sales_data_review.csv"
NEW_REVIEW = 100
TOP_K = 5

client = OpenAI(api_key=os.getenv("OPENAI_API_KEY"), model=CHAT_MODEL, temperature=0.1)

query = f"""SELECT * FROM {TABLE_NAME} WHERE order_id = '12345' LIMIT 1;"""

df = conn.cursor().execute(query).fetchall()
conn.close()



@st.cache_data(ttl=3600)
def load_data():
    if not os.path.exists(NEW_SALES_REVIEW):
        raise FileNotFoundError(f"{NEW_SALES_REVIEW} not found.")
    df = pd.read_csv(NEW_SALES_REVIEW)
    return df
st.title("Sales Data Analysis")
st.caption("Ask questions about your sales data and get insights.")