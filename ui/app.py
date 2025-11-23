import streamlit as st
from pyiceberg.catalog import Catalog, load_catalog
from pynessie.model import ContentKey
from pyiceberg.table import StaticTable
from pynessie import init as nessie_init
from pynessie.client import NessieClient
from confluent_kafka import Consumer
import pandas as pd
from graphviz import Digraph
import altair as alt
from datetime import datetime
import json
import re
import uuid
import os

minio_user = os.environ["PYICEBERG_S3_ACCESS_KEY_ID"]
minio_password = os.environ["PYICEBERG_S3_SECRET_ACCESS_KEY"]

@st.cache_resource
def get_nessie_client(endpoint: str = "http://nessie:19120/api/v1", verify: bool = False) -> NessieClient:
    """
    Initialize and cache a Nessie client across Streamlit reruns.

    Args:
        endpoint (str): The Nessie API endpoint URL.
        verify (bool): Whether to verify SSL certificates.

    Returns:
        NessieClient: A cached Nessie client instance.
    """
    client = nessie_init(
        config_dict={
            "endpoint": endpoint,
            "verify": verify
        }
    )
    return client

@st.cache_resource
def get_iceberg_catalog(ref: str = "main") -> Catalog:
    """
    Returns a cached PyIceberg Catalog instance configured for Nessie.

    The catalog is created only once and reused on subsequent calls.
    """
    catalog: Catalog = load_catalog(
        "nessie",
        **{
            "uri": f"http://nessie:19120/iceberg/{ref}/",
            "s3.endpoint": "http://minio:9000",
            "s3.access-key-id": f"{minio_user}",
            "s3.secret-access-key": f"{minio_password}",
            "s3.path-style-access": "true",
        },
    )
    return catalog

try:
    client = get_nessie_client()
except Exception as e:
    st.error(f"Failed to connect to Nessie client: {e}")

try:
    catalog = get_iceberg_catalog()
except Exception as e:
    st.error(f"Failed to connect to Iceberg catalog: {e}")


io_properties = {
    "s3.endpoint": "http://minio:9000",
    "s3.access-key-id": f"{minio_user}",
    "s3.secret-access-key": f"{minio_password}",
    "s3.path-style-access": "true",
    "io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",  # ensure correct FileIO
}

st.title("Demo - Iceberg Nessie Data Lakehouse")

# --- use tabs
tab0, tab1, tab2 = st.tabs(["View Table Data", "Manage Branches", "View Alerts"])

with tab0:

    st.subheader("📄 View Iceberg Table Data")

    NAMESPACE = "db"
    TABLE_NAME = "transactions"
    TABLE_IDENTIFIER = f"{NAMESPACE}.{TABLE_NAME}"

    # Select branch
    branches = [ref.name for ref in client.list_references().references]
    selected_branch = st.selectbox("Select branch", branches)  

    commits = list(client.get_log(start_ref=selected_branch))

    commit_records = []
    for c in commits:
        commit_records.append({
            "commit_hash": c.commit_meta.hash_,
            "timestamp": pd.to_datetime(c.commit_meta.commitTime),
            "commit_message": c.commit_meta.message,
        })

    snapshots_df = pd.DataFrame(commit_records)

    # --- Display human-friendly label
    snapshots_df["label"] = snapshots_df.apply(
        lambda r: f"{r.commit_hash[:8]} | {r.timestamp:%Y-%m-%d %H:%M:%S} | {r.commit_message}",
        axis=1
    )

    # --- Select commit in Streamlit UI
    selected_label = st.selectbox(f"Select commit (total {len(commits)} commits)", snapshots_df["label"], index=0)
    selected_snapshot = snapshots_df.loc[snapshots_df["label"] == selected_label].iloc[0]
    selected_hash = selected_snapshot["commit_hash"]

    # --- Get Iceberg metadata location from Nessie
    try:
        table_key = ContentKey.from_path_string(TABLE_IDENTIFIER)

        content = client.get_content(
            ref=selected_branch,
            hash_on_ref=selected_hash,
            content_key=table_key,
        )

        metadata_location = content.metadata_location

        if not metadata_location:
            st.warning("No metadataLocation found for this commit.")
            st.stop()

        st.info(f"""Selected commit: {selected_hash}
        Metadata file: `{metadata_location}`""")

        # --- Load historical table state
        table = StaticTable.from_metadata(metadata_location, io_properties)

        st.success(f"Loaded Iceberg table from commit {selected_hash[:8]}")

        # --- List snapshots
        snapshots = [
            {
                "snapshot_id": str(s.snapshot_id),
                "timestamp": pd.to_datetime(s.timestamp_ms, unit="ms"),
                "manifest_list": s.manifest_list,
            }
            for s in table.snapshots()
        ]

        st.subheader(f"Snapshots (total {len(snapshots)} snapshots at this commit)".format(len(snapshots)))
        st.dataframe(pd.DataFrame(snapshots), use_container_width=True)

        total_rows = table.current_snapshot().summary.get("total-records", "unknown") if table.current_snapshot() is not None else 0

        # --- Show data from that historical table
        st.subheader(f"Sample Data (total {total_rows} rows from this commit)")
        try:
            arrow_table = table.scan().to_arrow()
            df = arrow_table.to_pandas()
            st.dataframe(df, use_container_width=True)
        except Exception as e:
            st.warning(f"Could not load data rows: {e}")

    except Exception as e:
        st.error(f"Error loading table for commit {selected_hash}: {e}")


with tab1:

    st.subheader("Branch Infos")
    st.caption("View Branch Info")

    if st.button("Show Infos"):

        branches = client.list_references().references
        branch_names = [b.name for b in branches]

        results = []

        namespace = "db"
        table_name = "transactions"
        table_identifier = f"{namespace}.{table_name}"
        
        for branch in branch_names:
            try:        
                table = catalog.load_table(f"{table_identifier}@{branch}")

                snapshot = table.current_snapshot()

                if snapshot is not None:
                    total_rows = snapshot.summary.get("total-records", "unknown")
                    snapshot_id = str(snapshot.snapshot_id)
                    timestamp_ms = snapshot.timestamp_ms
                else:
                    total_rows = 0
                    snapshot_id = None
                    timestamp_ms = None

                # Convert timestamp safely to datetime or string
                ts_display = (
                    str(timestamp_ms)
                    if timestamp_ms is None
                    else datetime.fromtimestamp(timestamp_ms / 1000.0).isoformat()
                )

                results.append(
                    {
                        "branch": branch,
                        "rows": total_rows,
                        "snapshot_id": snapshot_id,
                        "timestamp": ts_display,
                    }
                )

            except Exception as e:
                st.error(f"Error: {e}")
                results.append({"branch": branch, "rows": None, "error": str(e)})

        df = pd.DataFrame(results)
        st.dataframe(df)


    st.subheader("Create New Branch")

    # Input for new branch
    new_branch = st.text_input("Name of new branch", "feature_x")

    if st.button("Create Branch"):
        try:
            # Get HEAD of main
            main_ref = client.get_reference("main")
            main_hash = main_ref.hash_

            # Modern pynessie syntax
            client.create_branch(
                branch=new_branch,
                ref="main",
                hash_on_ref=main_hash
            )

            st.success(f"Branch '{new_branch}' created from main@{main_hash}")
        except Exception as e:
            st.error(f"Failed to create branch: {e}")


    st.subheader("Merge Branches")

    #
    # --- Load all branch names ---
    branches = [ref.name for ref in client.list_references().references]

    if not branches:
        st.warning("No branches found in Nessie.")
    else:
        # --- Select source and target branches ---
        col1, col2 = st.columns(2)
        with col1:
            source_branch = st.selectbox("Source branch (to merge from)", branches, index=0)
        with col2:
            target_branch = st.selectbox("Target branch (to merge into)", branches, index=min(1, len(branches)-1))

        st.markdown("---")

        # --- Merge action ---
        if st.button("🔁 Merge Source → Target"):
            if source_branch == target_branch:
                st.error("Source and target branches must be different.")
            else:
                try:
                    source_ref = client.get_reference(source_branch)
                    target_ref = client.get_reference(target_branch)

                    client.merge(
                        from_ref=source_branch,
                        onto_branch=target_branch,
                        from_hash=source_ref.hash_,
                        old_hash=target_ref.hash_,
                    )
                    st.success(f"✅ Successfully merged **{source_branch}** into **{target_branch}**")
                except Exception as e:
                    st.error(f"❌ Merge failed: {e}")


    st.subheader("Show Branch Commits")

    # Use the official NessieClient instead of catalog._rest
    refs = client.list_references()

    branch_names = [r.name for r in refs.references]
    branch = st.selectbox("Choose branch", branch_names)

    # Slider to control how many commits to show
    max_commits = st.slider("Number of commits to display", 10, 200, 30, step=5)

    commits = list(client.get_log(start_ref=branch))
    commits = commits[:max_commits]

    data = [{
        "Hash": c.commit_meta.hash_[:7],
        "Commit Time": pd.to_datetime(c.commit_meta.commitTime),
        "Author": c.commit_meta.author,
        "Message": c.commit_meta.message.split("\n")[0]
    } for c in commits]

    df = pd.DataFrame(data)
    st.dataframe(df)


    if st.button("Show Commit Graph"):
        try:
            # Streamed fetch with early stop for responsiveness
            commits = []
            for i, c in enumerate(client.get_log(start_ref=branch)):
                if i >= max_commits:
                    break
                commits.append(c)

            if not commits:
                st.info("No commits found for this branch.")
            else:
                # --- Build DOT efficiently ---
                dot = Digraph(comment=f"Commit graph for {branch}")
                dot.attr(rankdir="TD", nodesep="0.3", ranksep="0.5")
                dot.attr("node",
                        shape="box",
                        style="rounded,filled",
                        fillcolor="#E8F5E9",
                        color="#81C784",
                        fontname="Helvetica",
                        fontsize="10",
                        width="1.2")

                # Build the graph (using short hashes)
                for c in commits:
                    cid = c.commit_meta.hash_[:7]
                    msg = c.commit_meta.message.split("\n", 1)[0][:50]
                    dot.node(cid, label=f"{cid}\\n{msg}")
                    # Add edges if parent exist
                    parent = getattr(c, "parent_commit_hash", None)
                    if parent:
                        dot.edge(cid, parent[:7])

                # --- Render efficiently in Streamlit ---
                st.graphviz_chart(dot)

                # Optionally show summary for context
                st.caption(f"Showing {len(commits)} latest commits on branch '{branch}'")

        except Exception as e:
            st.error(f"Failed to build graph: {e}")

    main_log = list(client.get_log(start_ref="main"))
    branch_log = list(client.get_log(start_ref=branch))

    main_hashes = set(c.commit_meta.hash_ for c in main_log)
    branch_hashes = set(c.commit_meta.hash_ for c in branch_log)

    ahead = branch_hashes - main_hashes
    behind = main_hashes - branch_hashes

    st.info(f"Branch '{branch}' is {len(ahead)} commits ahead, {len(behind)} behind 'main'")


with tab2:

    st.subheader("📊 Alerts (aggregated by key)")

    TOPIC = "alerts"

    # --- Button to read all messages ---
    if st.button("🔄 Read all messages"):
        messages = []

        GROUP_ID = f"streamlit_reader_{uuid.uuid4()}"

        consumer_conf = {
            "bootstrap.servers": "kafka:9092",
            "group.id": GROUP_ID,
            "auto.offset.reset": "earliest",
        }

        consumer = Consumer(consumer_conf)
        consumer.subscribe([TOPIC])

        no_message_count = 0

        with st.spinner("Reading all messages from the alerts topic... 🔌"):
            while True:

                msg = consumer.poll(1.0)

                if msg is None:
                    no_message_count += 1
                    if no_message_count >= 5:
                        break  # No more messages immediately available
                    else:
                        continue

                if msg.error():
                    st.warning(f"Kafka error: {msg.error()}")
                    continue

                no_message_count = 0

                value = msg.value().decode("utf-8").strip()

                key = message = None
                try:
                    value_json = json.loads(value)
                    key = value_json.get("key")
                    message = value_json.get("message")
                except json.JSONDecodeError as e:
                    st.error(f"Parsing error: {e}")
                    continue

                if key and message:
                    messages.append(f"👤 {key} → {message}")

            consumer.close()

        st.success(f"Read {len(messages)} messages from topic `{TOPIC}`")

        # --- Parse messages ---
        data = []
        for msg in messages:
            match = re.match(r"👤 (.+?) → (.+)", msg)
            if match:
                key, message = match.groups()
                if "Too many transactions" in message:
                    alert_type = "Too many transactions"
                elif "High-value transaction" in message:
                    alert_type = "High-value transaction"
                else:
                    alert_type = "Other"
                data.append({"key": key, "alert_type": alert_type})

        df = pd.DataFrame(data)

        if not df.empty:
            count_df = df.groupby(["key", "alert_type"]).size().reset_index(name="count")
            st.subheader("Alert counts per key")
            st.dataframe(count_df)

            chart = alt.Chart(count_df).mark_bar().encode(
                x=alt.X('key:N', title="Key"),
                y=alt.Y('count:Q', title="Number of Alerts"),
                color=alt.Color('alert_type:N', title="Alert Type")
            ).properties(width=600)  # Adjust width as needed

            st.altair_chart(chart, use_container_width=True)
        else:
            st.info("No alerts found in topic.")
