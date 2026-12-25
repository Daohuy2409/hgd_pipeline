# DỰ ÁN: PIPELINE DỮ LIỆU HỘ GIA ĐÌNH - NHÂN KHẨU (HDG -> MIRROR -> C360 -> BI & API)

Tài liệu này mô tả kiến trúc tổng thể, luồng dữ liệu, giải pháp kỹ thuật và bộ công nghệ sử dụng cho dự án **End-to-End Data Pipeline Hộ gia đình - Nhân khẩu (Customer 360)**.

---

## 1. Sơ đồ Kiến trúc Tổng thể (End-to-End Architecture)

```drawio
<mxfile>
  <diagram id="21rBYQX5UeE0Rx8dmxma" name="Page-1">
    <mxGraphModel dx="1844" dy="1956" grid="1" gridSize="10" guides="1" tooltips="0" connect="1" arrows="1" fold="1" page="1" pageScale="1" pageWidth="850" pageHeight="1100" math="0" shadow="0">
      <root>
        <mxCell id="0" />
        <mxCell id="1" parent="0" />
        <UserObject label="" mermaidData="{&#xa;  &quot;data&quot;: &quot;flowchart TD\n    subgraph GEN[\&quot;1. Tầng Giả lập &amp; Biến động Nguồn (Python Scripts)\&quot;]\n        G1[\&quot;Script 1: Initial Seed&lt;br/&gt;(Sinh dữ liệu nguồn + Cài cắm lỗi DQ)\&quot;]\n        G2[\&quot;Script 2: Delta Change Generator&lt;br/&gt;(INSERT / UPDATE / Đổi MA_CD / DELETE)\&quot;]\n    end\n\n    subgraph SRC[\&quot;2. Hệ thống DB Nguồn (Schema: vss)\&quot;]\n        S_NK[(\&quot;vss.vss_ho_gd_nhankhau&lt;br/&gt;PARTITION BY RANGE (ma_tinh)&lt;br/&gt;Khóa logic: (ma_cd, ma_ho_gd)\&quot;)]\n        S_DM[(\&quot;3 Bảng Danh mục Thực tế:&lt;br/&gt;- vss_dm_quoc_tich (243 dòng)&lt;br/&gt;- vss_dm_dantoc (113 dòng - có lịch sử)&lt;br/&gt;- vss_dm_dbhc (15.325 dòng - sáp nhập 2025)\&quot;)]\n    end\n\n    subgraph SYNC[\&quot;3. Tầng Đồng bộ: Batch Full Load &amp; Real-time CDC\&quot;]\n        FL[\&quot;Job Batch Full Load (Python Multiprocessing)&lt;br/&gt;Chia Partition theo dải MA_CD&lt;br/&gt;Đọc song song &amp; COPY Streaming\&quot;]\n        DBZ_SRC[\&quot;Debezium Postgres Source Connector&lt;br/&gt;(Plugin: pgoutput | snapshot.mode = no_data)\&quot;]\n        KAFKA[[\&quot;Apache Kafka 3.9 (KRaft Mode)&lt;br/&gt;Topic: vss_cdc.vss.vss_ho_gd_nhankhau&lt;br/&gt;(Nén LZ4 | 3 Partitions)\&quot;]]\n        DBZ_SINK[\&quot;Debezium JDBC Sink Connector&lt;br/&gt;(insert.mode = upsert | delete.enabled = true&lt;br/&gt;primary.key.fields = ma_cd, ma_ho_gd)\&quot;]\n    end\n\n    subgraph MIR[\&quot;4. Vùng Staging / Mirror (Schema: mirror)\&quot;]\n        M_NK[(\&quot;mirror.vss_ho_gd_nhankhau&lt;br/&gt;Bảng phẳng (Flat Table)&lt;br/&gt;Unique Index: (ma_cd, ma_ho_gd)\&quot;)]\n        M_DM[(\&quot;mirror.vss_dm_*&lt;br/&gt;(3 Bảng Danh mục Đồng bộ)\&quot;)]\n        TRIG[\&quot;Trigger: trg_mirror_nhankhau_cdc&lt;br/&gt;(Ghi nhận cả OLD.ma_cd &amp; NEW.ma_cd)\&quot;]\n    end\n\n    subgraph C360[\&quot;5. Tầng Chuẩn hóa &amp; Đồng bộ Kép (Schema: c360)\&quot;]\n        Q_TBL[(\&quot;Hàng đợi &amp; Điều khiển:&lt;br/&gt;- c360_sync_queue&lt;br/&gt;- c360_sync_control (Lock)&lt;br/&gt;- c360_sync_log\&quot;)]\n        MAP_TBL[(\&quot;Bảng Map Địa bàn 2025:&lt;br/&gt;- c360_map_dbhc_tinh&lt;br/&gt;- c360_map_dbhc_xa&lt;br/&gt;(HIEN_HANH / SAP_NHAP / MO_HO)\&quot;)]\n        ENGINE[\&quot;Engine Chuẩn hóa C360 (PL/pgSQL)&lt;br/&gt;Dùng chung 1 nguồn logic cho:&lt;br/&gt;1. Full Load toàn bảng&lt;br/&gt;2. Near Real-time (1 phút/lần qua Queue)\&quot;]\n        C360_TBL[(\&quot;c360.c360_thong_tin_ca_nhan&lt;br/&gt;(Mỗi MA_CD duy nhất 1 dòng chuẩn hóa&lt;br/&gt;+ Cờ chất lượng dữ liệu DQ_FLAGS)\&quot;)]\n    end\n\n    subgraph SERV[\&quot;6. Tầng Khai thác: Đối soát, BI Dashboard &amp; REST API\&quot;]\n        RECON[\&quot;Job Đối soát 3 Tầng&lt;br/&gt;(vss &lt;-&gt; mirror &lt;-&gt; c360)\&quot;]\n        BI[\&quot;BI Dashboard (Superset / Metabase / Streamlit)&lt;br/&gt;3 Nhóm Biểu đồ: Nhân khẩu, DQ, Sync Monitor\&quot;]\n        API[\&quot;REST API Service (FastAPI)&lt;br/&gt;4 Endpoints Tra cứu + X-API-Key (SHA-256)&lt;br/&gt;+ Async Batch Audit Log\&quot;]\n    end\n\n    G1 --&gt; S_NK &amp; S_DM\n    G2 --&gt; S_NK\n\n    S_NK &amp; S_DM ==&gt;|\&quot;Luồng 1: Batch Full Load\&quot;| FL\n    FL ==&gt; M_NK &amp; M_DM\n\n    S_NK -.-&gt;|\&quot;Luồng 2: WAL Logical CDC\&quot;| DBZ_SRC\n    DBZ_SRC -.-&gt; KAFKA\n    KAFKA -.-&gt; DBZ_SINK\n    DBZ_SINK -.-&gt;|\&quot;Upsert / Delete\&quot;| M_NK\n\n    M_DM --&gt; MAP_TBL\n    M_NK --&gt;|\&quot;Khi có INSERT/UPDATE/DELETE\&quot;| TRIG\n    TRIG --&gt; Q_TBL\n\n    M_NK &amp; MAP_TBL &amp; Q_TBL --&gt; ENGINE\n    ENGINE ==&gt;|\&quot;MERGE / DELETE\&quot;| C360_TBL\n\n    S_NK &amp; M_NK &amp; C360_TBL --&gt; RECON\n    C360_TBL --&gt; BI\n    C360_TBL --&gt; API&quot;,&#xa;  &quot;config&quot;: null&#xa;}" id="49">
          <mxCell connectable="0" parent="1" style="group;transparentBounds=1;editIcon=1;lockedGroup=0;groupPadding=10;" vertex="1">
            <mxGeometry as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="1. Tầng Giả lập &amp; Biến động Nguồn (Python Scripts)" mermaidId="n:GEN" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;verticalAlign=top;fillColor=light-dark(#ffffde,#1f2020);strokeColor=light-dark(#aaaa33,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="1. Tầng Giả lập &amp; Biến động Nguồn (Python Scripts)" id="2">
          <mxCell parent="49" style="html=1;whiteSpace=wrap;strokeWidth=1;verticalAlign=top;fillColor=light-dark(#ffffde,#1f2020);strokeColor=light-dark(#aaaa33,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="143" width="812" x="540" y="10" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="Script 1: Initial Seed&#xa;(Sinh dữ liệu nguồn + Cài cắm lỗi DQ)" mermaidId="n:G1" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="Script 1: Initial Seed&#xa;(Sinh dữ liệu nguồn + Cài cắm lỗi DQ)" id="3">
          <mxCell parent="2" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="73" width="332" x="445" y="45" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="Script 2: Delta Change Generator&#xa;(INSERT / UPDATE / Đổi MA_CD / DELETE)" mermaidId="n:G2" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="Script 2: Delta Change Generator&#xa;(INSERT / UPDATE / Đổi MA_CD / DELETE)" id="4">
          <mxCell parent="2" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="73" width="360" x="35" y="45" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="2. Hệ thống DB Nguồn (Schema: vss)" mermaidId="n:SRC" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;verticalAlign=top;fillColor=light-dark(#ffffde,#1f2020);strokeColor=light-dark(#aaaa33,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="2. Hệ thống DB Nguồn (Schema: vss)" id="5">
          <mxCell parent="49" style="html=1;whiteSpace=wrap;strokeWidth=1;verticalAlign=top;fillColor=light-dark(#ffffde,#1f2020);strokeColor=light-dark(#aaaa33,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="190" width="810" x="496" y="183" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="vss.vss_ho_gd_nhankhau&#xa;PARTITION BY RANGE (ma_tinh)&#xa;Khóa logic: (ma_cd, ma_ho_gd)" mermaidId="n:S_NK" mermaidBaseStyle="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="vss.vss_ho_gd_nhankhau&#xa;PARTITION BY RANGE (ma_tinh)&#xa;Khóa logic: (ma_cd, ma_ho_gd)" id="6">
          <mxCell parent="5" style="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="101" width="241" x="534" y="55" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="3 Bảng Danh mục Thực tế:&#xa;- vss_dm_quoc_tich (243 dòng)&#xa;- vss_dm_dantoc (113 dòng - có lịch sử)&#xa;- vss_dm_dbhc (15.325 dòng - sáp nhập 2025)" mermaidId="n:S_DM" mermaidBaseStyle="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="3 Bảng Danh mục Thực tế:&#xa;- vss_dm_quoc_tich (243 dòng)&#xa;- vss_dm_dantoc (113 dòng - có lịch sử)&#xa;- vss_dm_dbhc (15.325 dòng - sáp nhập 2025)" id="7">
          <mxCell parent="5" style="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="120" width="342" x="35" y="45" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="3. Tầng Đồng bộ: Batch Full Load &amp; Real-time CDC" mermaidId="n:SYNC" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;verticalAlign=top;fillColor=light-dark(#ffffde,#1f2020);strokeColor=light-dark(#aaaa33,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="3. Tầng Đồng bộ: Batch Full Load &amp; Real-time CDC" id="8">
          <mxCell parent="49" style="html=1;whiteSpace=wrap;strokeWidth=1;verticalAlign=top;fillColor=light-dark(#ffffde,#1f2020);strokeColor=light-dark(#aaaa33,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="429" width="895" x="412" y="422" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="Job Batch Full Load (Python Multiprocessing)&#xa;Chia Partition theo dải MA_CD&#xa;Đọc song song &amp; COPY Streaming" mermaidId="n:FL" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="Job Batch Full Load (Python Multiprocessing)&#xa;Chia Partition theo dải MA_CD&#xa;Đọc song song &amp; COPY Streaming" id="9">
          <mxCell parent="8" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="93" width="382" x="478" y="45" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="Debezium Postgres Source Connector&#xa;(Plugin: pgoutput | snapshot.mode = no_data)" mermaidId="n:DBZ_SRC" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="Debezium Postgres Source Connector&#xa;(Plugin: pgoutput | snapshot.mode = no_data)" id="10">
          <mxCell parent="8" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="73" width="393" x="35" y="55" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="Apache Kafka 3.9 (KRaft Mode)&#xa;Topic: vss_cdc.vss.vss_ho_gd_nhankhau&#xa;(Nén LZ4 | 3 Partitions)" mermaidId="n:KAFKA" mermaidBaseStyle="html=1;strokeWidth=1;shape=process;whiteSpace=wrap;size=0.04;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="Apache Kafka 3.9 (KRaft Mode)&#xa;Topic: vss_cdc.vss.vss_ho_gd_nhankhau&#xa;(Nén LZ4 | 3 Partitions)" id="11">
          <mxCell parent="8" style="html=1;strokeWidth=1;shape=process;whiteSpace=wrap;size=0.04;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="73" width="315" x="214" y="188" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="Debezium JDBC Sink Connector&#xa;(insert.mode = upsert | delete.enabled = true&#xa;primary.key.fields = ma_cd, ma_ho_gd)" mermaidId="n:DBZ_SINK" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="Debezium JDBC Sink Connector&#xa;(insert.mode = upsert | delete.enabled = true&#xa;primary.key.fields = ma_cd, ma_ho_gd)" id="12">
          <mxCell parent="8" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="93" width="391" x="176" y="311" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:DBZ_SRC-&gt;KAFKA#0" mermaidBaseStyle="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.68;exitY=1;entryX=0.5;entryY=0;" mermaidBaseValue="" id="43">
          <mxCell edge="1" parent="8" source="10" style="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.68;exitY=1;entryX=0.5;entryY=0;" target="11">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="372" y="163" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:KAFKA-&gt;DBZ_SINK#0" mermaidBaseStyle="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0.5;entryY=0;" mermaidBaseValue="" id="44">
          <mxCell edge="1" parent="8" source="11" style="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0.5;entryY=0;" target="12">
            <mxGeometry relative="1" as="geometry">
              <Array as="points" />
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="4. Vùng Staging / Mirror (Schema: mirror)" mermaidId="n:MIR" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;verticalAlign=top;fillColor=light-dark(#ffffde,#1f2020);strokeColor=light-dark(#aaaa33,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="4. Vùng Staging / Mirror (Schema: mirror)" id="13">
          <mxCell parent="49" style="html=1;whiteSpace=wrap;strokeWidth=1;verticalAlign=top;fillColor=light-dark(#ffffde,#1f2020);strokeColor=light-dark(#aaaa33,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="321" width="1184" x="10" y="900" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="mirror.vss_ho_gd_nhankhau&#xa;Bảng phẳng (Flat Table)&#xa;Unique Index: (ma_cd, ma_ho_gd)" mermaidId="n:M_NK" mermaidBaseStyle="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="mirror.vss_ho_gd_nhankhau&#xa;Bảng phẳng (Flat Table)&#xa;Unique Index: (ma_cd, ma_ho_gd)" id="14">
          <mxCell parent="13" style="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="101" width="262" x="887" y="45" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="mirror.vss_dm_*&#xa;(3 Bảng Danh mục Đồng bộ)" mermaidId="n:M_DM" mermaidBaseStyle="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="mirror.vss_dm_*&#xa;(3 Bảng Danh mục Đồng bộ)" id="15">
          <mxCell parent="13" style="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="81" width="217" x="435" y="215" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="Trigger: trg_mirror_nhankhau_cdc&#xa;(Ghi nhận cả OLD.ma_cd &amp; NEW.ma_cd)" mermaidId="n:TRIG" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="Trigger: trg_mirror_nhankhau_cdc&#xa;(Ghi nhận cả OLD.ma_cd &amp; NEW.ma_cd)" id="16">
          <mxCell parent="13" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="73" width="350" x="35" y="219" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="Khi có INSERT/UPDATE/DELETE" mermaidId="e:M_NK-&gt;TRIG#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0;exitY=0.63;entryX=0.5;entryY=0;" mermaidBaseValue="Khi có INSERT/UPDATE/DELETE" id="45">
          <mxCell edge="1" parent="13" source="14" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0;exitY=0.63;entryX=0.5;entryY=0;" target="16">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="210" y="181" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="5. Tầng Chuẩn hóa &amp; Đồng bộ Kép (Schema: c360)" mermaidId="n:C360" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;verticalAlign=top;fillColor=light-dark(#ffffde,#1f2020);strokeColor=light-dark(#aaaa33,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="5. Tầng Chuẩn hóa &amp; Đồng bộ Kép (Schema: c360)" id="17">
          <mxCell parent="49" style="html=1;whiteSpace=wrap;strokeWidth=1;verticalAlign=top;fillColor=light-dark(#ffffde,#1f2020);strokeColor=light-dark(#aaaa33,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="522" width="829" x="81" y="1251" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="Hàng đợi &amp; Điều khiển:&#xa;- c360_sync_queue&#xa;- c360_sync_control (Lock)&#xa;- c360_sync_log" mermaidId="n:Q_TBL" mermaidBaseStyle="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="Hàng đợi &amp; Điều khiển:&#xa;- c360_sync_queue&#xa;- c360_sync_control (Lock)&#xa;- c360_sync_log" id="18">
          <mxCell parent="17" style="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="120" width="207" x="35" y="45" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="Bảng Map Địa bàn 2025:&#xa;- c360_map_dbhc_tinh&#xa;- c360_map_dbhc_xa&#xa;(HIEN_HANH / SAP_NHAP / MO_HO)" mermaidId="n:MAP_TBL" mermaidBaseStyle="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="Bảng Map Địa bàn 2025:&#xa;- c360_map_dbhc_tinh&#xa;- c360_map_dbhc_xa&#xa;(HIEN_HANH / SAP_NHAP / MO_HO)" id="19">
          <mxCell parent="17" style="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="120" width="270" x="337" y="45" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="Engine Chuẩn hóa C360 (PL/pgSQL)&#xa;Dùng chung 1 nguồn logic cho:&#xa;1. Full Load toàn bảng&#xa;2. Near Real-time (1 phút/lần qua Queue)" mermaidId="n:ENGINE" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="Engine Chuẩn hóa C360 (PL/pgSQL)&#xa;Dùng chung 1 nguồn logic cho:&#xa;1. Full Load toàn bảng&#xa;2. Near Real-time (1 phút/lần qua Queue)" id="20">
          <mxCell parent="17" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="112" width="362" x="432" y="215" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="c360.c360_thong_tin_ca_nhan&#xa;(Mỗi MA_CD duy nhất 1 dòng chuẩn hóa&#xa;+ Cờ chất lượng dữ liệu DQ_FLAGS)" mermaidId="n:C360_TBL" mermaidBaseStyle="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="c360.c360_thong_tin_ca_nhan&#xa;(Mỗi MA_CD duy nhất 1 dòng chuẩn hóa&#xa;+ Cờ chất lượng dữ liệu DQ_FLAGS)" id="21">
          <mxCell parent="17" style="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="101" width="300" x="463" y="396" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:MAP_TBL-&gt;ENGINE#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0.23;entryY=0;" mermaidBaseValue="" id="46">
          <mxCell edge="1" parent="17" source="19" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0.23;entryY=0;" target="20">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="472" y="190" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:Q_TBL-&gt;ENGINE#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0;entryY=0.22;" mermaidBaseValue="" id="47">
          <mxCell edge="1" parent="17" source="18" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0;entryY=0.22;" target="20">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="139" y="190" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="MERGE / DELETE" mermaidId="e:ENGINE-&gt;C360_TBL#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeWidth=3.5;endSize=3;startSize=3;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0.5;entryY=0;" mermaidBaseValue="MERGE / DELETE" id="48">
          <mxCell edge="1" parent="17" source="20" style="curved=1;startArrow=none;endArrow=block;endSize=3;strokeWidth=3.5;startSize=3;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0.5;entryY=0;" target="21">
            <mxGeometry relative="1" as="geometry">
              <Array as="points" />
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="6. Tầng Khai thác: Đối soát, BI Dashboard &amp; REST API" mermaidId="n:SERV" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;verticalAlign=top;fillColor=light-dark(#ffffde,#1f2020);strokeColor=light-dark(#aaaa33,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="6. Tầng Khai thác: Đối soát, BI Dashboard &amp; REST API" id="22">
          <mxCell parent="49" style="html=1;whiteSpace=wrap;strokeWidth=1;verticalAlign=top;fillColor=light-dark(#ffffde,#1f2020);strokeColor=light-dark(#aaaa33,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="163" width="1330" x="34" y="1803" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="Job Đối soát 3 Tầng&#xa;(vss &lt;-&gt; mirror &lt;-&gt; c360)" mermaidId="n:RECON" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="Job Đối soát 3 Tầng&#xa;(vss &lt;-&gt; mirror &lt;-&gt; c360)" id="23">
          <mxCell parent="22" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="73" width="235" x="1060" y="55" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="BI Dashboard (Superset / Metabase / Streamlit)&#xa;3 Nhóm Biểu đồ: Nhân khẩu, DQ, Sync Monitor" mermaidId="n:BI" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="BI Dashboard (Superset / Metabase / Streamlit)&#xa;3 Nhóm Biểu đồ: Nhân khẩu, DQ, Sync Monitor" id="24">
          <mxCell parent="22" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="73" width="401" x="449" y="55" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="REST API Service (FastAPI)&#xa;4 Endpoints Tra cứu + X-API-Key (SHA-256)&#xa;+ Async Batch Audit Log" mermaidId="n:API" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="REST API Service (FastAPI)&#xa;4 Endpoints Tra cứu + X-API-Key (SHA-256)&#xa;+ Async Batch Audit Log" id="25">
          <mxCell parent="22" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="93" width="364" x="35" y="45" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:G1-&gt;S_NK#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0.5;entryY=0;" mermaidBaseValue="" id="26">
          <mxCell edge="1" parent="49" source="3" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0.5;entryY=0;" target="6">
            <mxGeometry relative="1" as="geometry">
              <Array as="points" />
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:G1-&gt;S_DM#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0;exitY=0.81;entryX=0.5;entryY=0;" mermaidBaseValue="" id="27">
          <mxCell edge="1" parent="49" source="3" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0;exitY=0.81;entryX=0.5;entryY=0;" target="7">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="702" y="153" />
                <mxPoint x="702" y="178" />
                <mxPoint x="702" y="203" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:G2-&gt;S_NK#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.55;exitY=1;entryX=0;entryY=0.22;" mermaidBaseValue="" id="28">
          <mxCell edge="1" parent="49" source="4" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.55;exitY=1;entryX=0;entryY=0.22;" target="6">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="787" y="153" />
                <mxPoint x="787" y="178" />
                <mxPoint x="787" y="203" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="Luồng 1: Batch Full Load" mermaidId="e:S_NK-&gt;FL#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeWidth=3.5;endSize=3;startSize=3;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.9;exitY=1;entryX=0.89;entryY=0;" mermaidBaseValue="Luồng 1: Batch Full Load" id="29">
          <mxCell edge="1" parent="49" source="6" style="curved=1;startArrow=none;endArrow=block;endSize=3;strokeWidth=3.5;startSize=3;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.9;exitY=1;entryX=0.89;entryY=0;" target="9">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="1311" y="373" />
                <mxPoint x="1311" y="408" />
                <mxPoint x="1311" y="442" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="Luồng 1: Batch Full Load" mermaidId="e:S_DM-&gt;FL#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeWidth=3.5;endSize=3;startSize=3;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.97;entryX=0.3;entryY=0;" mermaidBaseValue="Luồng 1: Batch Full Load" id="30">
          <mxCell edge="1" parent="49" source="7" style="curved=1;startArrow=none;endArrow=block;endSize=3;strokeWidth=3.5;startSize=3;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.97;entryX=0.3;entryY=0;" target="9">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="963" y="373" />
                <mxPoint x="963" y="408" />
                <mxPoint x="963" y="442" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:FL-&gt;M_NK#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeWidth=3.5;endSize=3;startSize=3;strokeColor=light-dark(#333333,#cccccc);exitX=0.74;exitY=1;entryX=0.99;entryY=0;" mermaidBaseValue="" id="31">
          <mxCell edge="1" parent="49" source="9" style="curved=1;startArrow=none;endArrow=block;endSize=3;strokeWidth=3.5;startSize=3;strokeColor=light-dark(#333333,#cccccc);exitX=0.74;exitY=1;entryX=0.99;entryY=0;" target="14">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="1221" y="585" />
                <mxPoint x="1221" y="647" />
                <mxPoint x="1221" y="708" />
                <mxPoint x="1221" y="780" />
                <mxPoint x="1221" y="851" />
                <mxPoint x="1221" y="886" />
                <mxPoint x="1221" y="920" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:FL-&gt;M_DM#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeWidth=3.5;endSize=3;startSize=3;strokeColor=light-dark(#333333,#cccccc);exitX=0;exitY=0.77;entryX=0.5;entryY=0;" mermaidBaseValue="" id="32">
          <mxCell edge="1" parent="49" source="9" style="curved=1;startArrow=none;endArrow=block;endSize=3;strokeWidth=3.5;startSize=3;strokeColor=light-dark(#333333,#cccccc);exitX=0;exitY=0.77;entryX=0.5;entryY=0;" target="15">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="553" y="585" />
                <mxPoint x="553" y="647" />
                <mxPoint x="553" y="708" />
                <mxPoint x="553" y="780" />
                <mxPoint x="553" y="851" />
                <mxPoint x="553" y="886" />
                <mxPoint x="553" y="920" />
                <mxPoint x="553" y="996" />
                <mxPoint x="553" y="1081" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="Luồng 2: WAL Logical CDC" mermaidId="e:S_NK-&gt;DBZ_SRC#0" mermaidBaseStyle="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0;exitY=0.69;entryX=0.5;entryY=0;" mermaidBaseValue="Luồng 2: WAL Logical CDC" id="33">
          <mxCell edge="1" parent="49" source="6" style="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0;exitY=0.69;entryX=0.5;entryY=0;" target="10">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="643" y="373" />
                <mxPoint x="643" y="408" />
                <mxPoint x="643" y="442" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="Upsert / Delete" mermaidId="e:DBZ_SINK-&gt;M_NK#0" mermaidBaseStyle="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0;entryY=0.1;" mermaidBaseValue="Upsert / Delete" id="34">
          <mxCell edge="1" parent="49" source="12" style="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0;entryY=0.1;" target="14">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="784" y="851" />
                <mxPoint x="784" y="886" />
                <mxPoint x="784" y="920" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:M_DM-&gt;MAP_TBL#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0.5;entryY=0;" mermaidBaseValue="" id="35">
          <mxCell edge="1" parent="49" source="15" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0.5;entryY=0;" target="19">
            <mxGeometry relative="1" as="geometry">
              <Array as="points" />
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:TRIG-&gt;Q_TBL#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0.5;entryY=0;" mermaidBaseValue="" id="36">
          <mxCell edge="1" parent="49" source="16" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0.5;entryY=0;" target="18">
            <mxGeometry relative="1" as="geometry">
              <Array as="points" />
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:M_NK-&gt;ENGINE#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.36;exitY=1;entryX=1;entryY=0.02;" mermaidBaseValue="" id="37">
          <mxCell edge="1" parent="49" source="14" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.36;exitY=1;entryX=1;entryY=0.02;" target="20">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="966" y="1081" />
                <mxPoint x="966" y="1156" />
                <mxPoint x="966" y="1221" />
                <mxPoint x="966" y="1246" />
                <mxPoint x="966" y="1271" />
                <mxPoint x="966" y="1356" />
                <mxPoint x="966" y="1441" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:S_NK-&gt;RECON#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.72;entryX=1;entryY=0.21;" mermaidBaseValue="" id="38">
          <mxCell edge="1" parent="49" source="6" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.72;entryX=1;entryY=0.21;" target="23">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="1594" y="373" />
                <mxPoint x="1594" y="408" />
                <mxPoint x="1594" y="442" />
                <mxPoint x="1594" y="514" />
                <mxPoint x="1594" y="585" />
                <mxPoint x="1594" y="647" />
                <mxPoint x="1594" y="708" />
                <mxPoint x="1594" y="780" />
                <mxPoint x="1594" y="851" />
                <mxPoint x="1594" y="886" />
                <mxPoint x="1594" y="920" />
                <mxPoint x="1594" y="996" />
                <mxPoint x="1594" y="1081" />
                <mxPoint x="1594" y="1156" />
                <mxPoint x="1594" y="1221" />
                <mxPoint x="1594" y="1246" />
                <mxPoint x="1594" y="1271" />
                <mxPoint x="1594" y="1356" />
                <mxPoint x="1594" y="1441" />
                <mxPoint x="1594" y="1522" />
                <mxPoint x="1594" y="1613" />
                <mxPoint x="1594" y="1698" />
                <mxPoint x="1594" y="1773" />
                <mxPoint x="1594" y="1798" />
                <mxPoint x="1594" y="1823" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:M_NK-&gt;RECON#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.9;entryX=0.7;entryY=0;" mermaidBaseValue="" id="39">
          <mxCell edge="1" parent="49" source="14" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.9;entryX=0.7;entryY=0;" target="23">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="1302" y="1081" />
                <mxPoint x="1302" y="1156" />
                <mxPoint x="1302" y="1221" />
                <mxPoint x="1302" y="1246" />
                <mxPoint x="1302" y="1271" />
                <mxPoint x="1302" y="1356" />
                <mxPoint x="1302" y="1441" />
                <mxPoint x="1302" y="1522" />
                <mxPoint x="1302" y="1613" />
                <mxPoint x="1302" y="1698" />
                <mxPoint x="1302" y="1773" />
                <mxPoint x="1302" y="1798" />
                <mxPoint x="1302" y="1823" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:C360_TBL-&gt;RECON#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.9;entryX=0;entryY=0.01;" mermaidBaseValue="" id="40">
          <mxCell edge="1" parent="49" source="21" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.9;entryX=0;entryY=0.01;" target="23">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="976" y="1773" />
                <mxPoint x="976" y="1798" />
                <mxPoint x="976" y="1823" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:C360_TBL-&gt;BI#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.48;exitY=1;entryX=0.5;entryY=0;" mermaidBaseValue="" id="41">
          <mxCell edge="1" parent="49" source="21" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.48;exitY=1;entryX=0.5;entryY=0;" target="24">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="684" y="1773" />
                <mxPoint x="684" y="1798" />
                <mxPoint x="684" y="1823" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:C360_TBL-&gt;API#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0;exitY=0.75;entryX=0.5;entryY=0;" mermaidBaseValue="" id="42">
          <mxCell edge="1" parent="49" source="21" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0;exitY=0.75;entryX=0.5;entryY=0;" target="25">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="251" y="1773" />
                <mxPoint x="251" y="1798" />
                <mxPoint x="251" y="1823" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
      </root>
    </mxGraphModel>
  </diagram>
</mxfile>

```raph SERV[\&quot;6. Tầng Khai thác: Đối soát, BI Dashboard &amp; REST API\&quot;]\n        RECON[\&quot;Job Đối soát 3 Tầng&lt;br/&gt;(vss &lt;-&gt; mirror &lt;-&gt; c360)\&quot;]\n        BI[\&quot;BI Dashboard (Superset / Metabase / Streamlit)&lt;br/&gt;3 Nhóm Biểu đồ: Nhân khẩu, DQ, Sync Monitor\&quot;]\n        API[\&quot;REST API Service (FastAPI)&lt;br/&gt;4 Endpoints Tra cứu + X-API-Key (SHA-256)&lt;br/&gt;+ Async Batch Audit Log\&quot;]\n    end\n\n    G1 --&gt; S_NK &amp; S_DM\n    G2 --&gt; S_NK\n\n    S_NK &amp; S_DM ==&gt;|\&quot;Luồng 1: Batch Full Load\&quot;| FL\n    FL ==&gt; M_NK &amp; M_DM\n\n    S_NK -.-&gt;|\&quot;Luồng 2: WAL Logical CDC\&quot;| DBZ_SRC\n    DBZ_SRC -.-&gt; KAFKA\n    KAFKA -.-&gt; DBZ_SINK\n    DBZ_SINK -.-&gt;|\&quot;Upsert / Delete\&quot;| M_NK\n\n    M_DM --&gt; MAP_TBL\n    M_NK --&gt;|\&quot;Khi có INSERT/UPDATE/DELETE\&quot;| TRIG\n    TRIG --&gt; Q_TBL\n\n    M_NK &amp; MAP_TBL &amp; Q_TBL --&gt; ENGINE\n    ENGINE ==&gt;|\&quot;MERGE / DELETE\&quot;| C360_TBL\n\n    S_NK &amp; M_NK &amp; C360_TBL --&gt; RECON\n    C360_TBL --&gt; BI\n    C360_TBL --&gt; API&quot;,&#xa;  &quot;config&quot;: null&#xa;}" id="49">
          <mxCell connectable="0" parent="1" style="group;transparentBounds=1;editIcon=1;lockedGroup=0;groupPadding=10;" vertex="1">
            <mxGeometry as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="1. Tầng Giả lập &amp; Biến động Nguồn (Python Scripts)" mermaidId="n:GEN" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;verticalAlign=top;fillColor=light-dark(#ffffde,#1f2020);strokeColor=light-dark(#aaaa33,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="1. Tầng Giả lập &amp; Biến động Nguồn (Python Scripts)" id="2">
          <mxCell parent="49" style="html=1;whiteSpace=wrap;strokeWidth=1;verticalAlign=top;fillColor=light-dark(#ffffde,#1f2020);strokeColor=light-dark(#aaaa33,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="143" width="812" x="540" y="10" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="Script 1: Initial Seed&#xa;(Sinh dữ liệu nguồn + Cài cắm lỗi DQ)" mermaidId="n:G1" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="Script 1: Initial Seed&#xa;(Sinh dữ liệu nguồn + Cài cắm lỗi DQ)" id="3">
          <mxCell parent="2" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="73" width="332" x="445" y="45" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="Script 2: Delta Change Generator&#xa;(INSERT / UPDATE / Đổi MA_CD / DELETE)" mermaidId="n:G2" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="Script 2: Delta Change Generator&#xa;(INSERT / UPDATE / Đổi MA_CD / DELETE)" id="4">
          <mxCell parent="2" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="73" width="360" x="35" y="45" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="2. Hệ thống DB Nguồn (Schema: vss)" mermaidId="n:SRC" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;verticalAlign=top;fillColor=light-dark(#ffffde,#1f2020);strokeColor=light-dark(#aaaa33,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="2. Hệ thống DB Nguồn (Schema: vss)" id="5">
          <mxCell parent="49" style="html=1;whiteSpace=wrap;strokeWidth=1;verticalAlign=top;fillColor=light-dark(#ffffde,#1f2020);strokeColor=light-dark(#aaaa33,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="190" width="810" x="496" y="183" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="vss.vss_ho_gd_nhankhau&#xa;PARTITION BY RANGE (ma_tinh)&#xa;Khóa logic: (ma_cd, ma_ho_gd)" mermaidId="n:S_NK" mermaidBaseStyle="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="vss.vss_ho_gd_nhankhau&#xa;PARTITION BY RANGE (ma_tinh)&#xa;Khóa logic: (ma_cd, ma_ho_gd)" id="6">
          <mxCell parent="5" style="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="101" width="241" x="534" y="55" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="3 Bảng Danh mục Thực tế:&#xa;- vss_dm_quoc_tich (243 dòng)&#xa;- vss_dm_dantoc (113 dòng - có lịch sử)&#xa;- vss_dm_dbhc (15.325 dòng - sáp nhập 2025)" mermaidId="n:S_DM" mermaidBaseStyle="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="3 Bảng Danh mục Thực tế:&#xa;- vss_dm_quoc_tich (243 dòng)&#xa;- vss_dm_dantoc (113 dòng - có lịch sử)&#xa;- vss_dm_dbhc (15.325 dòng - sáp nhập 2025)" id="7">
          <mxCell parent="5" style="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="120" width="342" x="35" y="45" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="3. Tầng Đồng bộ: Batch Full Load &amp; Real-time CDC" mermaidId="n:SYNC" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;verticalAlign=top;fillColor=light-dark(#ffffde,#1f2020);strokeColor=light-dark(#aaaa33,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="3. Tầng Đồng bộ: Batch Full Load &amp; Real-time CDC" id="8">
          <mxCell parent="49" style="html=1;whiteSpace=wrap;strokeWidth=1;verticalAlign=top;fillColor=light-dark(#ffffde,#1f2020);strokeColor=light-dark(#aaaa33,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="429" width="895" x="412" y="422" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="Job Batch Full Load (Python Multiprocessing)&#xa;Chia Partition theo dải MA_CD&#xa;Đọc song song &amp; COPY Streaming" mermaidId="n:FL" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="Job Batch Full Load (Python Multiprocessing)&#xa;Chia Partition theo dải MA_CD&#xa;Đọc song song &amp; COPY Streaming" id="9">
          <mxCell parent="8" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="93" width="382" x="478" y="45" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="Debezium Postgres Source Connector&#xa;(Plugin: pgoutput | snapshot.mode = no_data)" mermaidId="n:DBZ_SRC" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="Debezium Postgres Source Connector&#xa;(Plugin: pgoutput | snapshot.mode = no_data)" id="10">
          <mxCell parent="8" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="73" width="393" x="35" y="55" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="Apache Kafka 3.9 (KRaft Mode)&#xa;Topic: vss_cdc.vss.vss_ho_gd_nhankhau&#xa;(Nén LZ4 | 3 Partitions)" mermaidId="n:KAFKA" mermaidBaseStyle="html=1;strokeWidth=1;shape=process;whiteSpace=wrap;size=0.04;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="Apache Kafka 3.9 (KRaft Mode)&#xa;Topic: vss_cdc.vss.vss_ho_gd_nhankhau&#xa;(Nén LZ4 | 3 Partitions)" id="11">
          <mxCell parent="8" style="html=1;strokeWidth=1;shape=process;whiteSpace=wrap;size=0.04;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="73" width="315" x="214" y="188" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="Debezium JDBC Sink Connector&#xa;(insert.mode = upsert | delete.enabled = true&#xa;primary.key.fields = ma_cd, ma_ho_gd)" mermaidId="n:DBZ_SINK" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="Debezium JDBC Sink Connector&#xa;(insert.mode = upsert | delete.enabled = true&#xa;primary.key.fields = ma_cd, ma_ho_gd)" id="12">
          <mxCell parent="8" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="93" width="391" x="176" y="311" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:DBZ_SRC-&gt;KAFKA#0" mermaidBaseStyle="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.68;exitY=1;entryX=0.5;entryY=0;" mermaidBaseValue="" id="43">
          <mxCell edge="1" parent="8" source="10" style="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.68;exitY=1;entryX=0.5;entryY=0;" target="11">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="372" y="163" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:KAFKA-&gt;DBZ_SINK#0" mermaidBaseStyle="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0.5;entryY=0;" mermaidBaseValue="" id="44">
          <mxCell edge="1" parent="8" source="11" style="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0.5;entryY=0;" target="12">
            <mxGeometry relative="1" as="geometry">
              <Array as="points" />
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="4. Vùng Staging / Mirror (Schema: mirror)" mermaidId="n:MIR" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;verticalAlign=top;fillColor=light-dark(#ffffde,#1f2020);strokeColor=light-dark(#aaaa33,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="4. Vùng Staging / Mirror (Schema: mirror)" id="13">
          <mxCell parent="49" style="html=1;whiteSpace=wrap;strokeWidth=1;verticalAlign=top;fillColor=light-dark(#ffffde,#1f2020);strokeColor=light-dark(#aaaa33,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="321" width="1184" x="10" y="900" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="mirror.vss_ho_gd_nhankhau&#xa;Bảng phẳng (Flat Table)&#xa;Unique Index: (ma_cd, ma_ho_gd)" mermaidId="n:M_NK" mermaidBaseStyle="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="mirror.vss_ho_gd_nhankhau&#xa;Bảng phẳng (Flat Table)&#xa;Unique Index: (ma_cd, ma_ho_gd)" id="14">
          <mxCell parent="13" style="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="101" width="262" x="887" y="45" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="mirror.vss_dm_*&#xa;(3 Bảng Danh mục Đồng bộ)" mermaidId="n:M_DM" mermaidBaseStyle="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="mirror.vss_dm_*&#xa;(3 Bảng Danh mục Đồng bộ)" id="15">
          <mxCell parent="13" style="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="81" width="217" x="435" y="215" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="Trigger: trg_mirror_nhankhau_cdc&#xa;(Ghi nhận cả OLD.ma_cd &amp; NEW.ma_cd)" mermaidId="n:TRIG" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="Trigger: trg_mirror_nhankhau_cdc&#xa;(Ghi nhận cả OLD.ma_cd &amp; NEW.ma_cd)" id="16">
          <mxCell parent="13" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="73" width="350" x="35" y="219" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="Khi có INSERT/UPDATE/DELETE" mermaidId="e:M_NK-&gt;TRIG#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0;exitY=0.63;entryX=0.5;entryY=0;" mermaidBaseValue="Khi có INSERT/UPDATE/DELETE" id="45">
          <mxCell edge="1" parent="13" source="14" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0;exitY=0.63;entryX=0.5;entryY=0;" target="16">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="210" y="181" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="5. Tầng Chuẩn hóa &amp; Đồng bộ Kép (Schema: c360)" mermaidId="n:C360" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;verticalAlign=top;fillColor=light-dark(#ffffde,#1f2020);strokeColor=light-dark(#aaaa33,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="5. Tầng Chuẩn hóa &amp; Đồng bộ Kép (Schema: c360)" id="17">
          <mxCell parent="49" style="html=1;whiteSpace=wrap;strokeWidth=1;verticalAlign=top;fillColor=light-dark(#ffffde,#1f2020);strokeColor=light-dark(#aaaa33,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="522" width="829" x="81" y="1251" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="Hàng đợi &amp; Điều khiển:&#xa;- c360_sync_queue&#xa;- c360_sync_control (Lock)&#xa;- c360_sync_log" mermaidId="n:Q_TBL" mermaidBaseStyle="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="Hàng đợi &amp; Điều khiển:&#xa;- c360_sync_queue&#xa;- c360_sync_control (Lock)&#xa;- c360_sync_log" id="18">
          <mxCell parent="17" style="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="120" width="207" x="35" y="45" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="Bảng Map Địa bàn 2025:&#xa;- c360_map_dbhc_tinh&#xa;- c360_map_dbhc_xa&#xa;(HIEN_HANH / SAP_NHAP / MO_HO)" mermaidId="n:MAP_TBL" mermaidBaseStyle="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="Bảng Map Địa bàn 2025:&#xa;- c360_map_dbhc_tinh&#xa;- c360_map_dbhc_xa&#xa;(HIEN_HANH / SAP_NHAP / MO_HO)" id="19">
          <mxCell parent="17" style="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="120" width="270" x="337" y="45" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="Engine Chuẩn hóa C360 (PL/pgSQL)&#xa;Dùng chung 1 nguồn logic cho:&#xa;1. Full Load toàn bảng&#xa;2. Near Real-time (1 phút/lần qua Queue)" mermaidId="n:ENGINE" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="Engine Chuẩn hóa C360 (PL/pgSQL)&#xa;Dùng chung 1 nguồn logic cho:&#xa;1. Full Load toàn bảng&#xa;2. Near Real-time (1 phút/lần qua Queue)" id="20">
          <mxCell parent="17" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="112" width="362" x="432" y="215" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="c360.c360_thong_tin_ca_nhan&#xa;(Mỗi MA_CD duy nhất 1 dòng chuẩn hóa&#xa;+ Cờ chất lượng dữ liệu DQ_FLAGS)" mermaidId="n:C360_TBL" mermaidBaseStyle="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="c360.c360_thong_tin_ca_nhan&#xa;(Mỗi MA_CD duy nhất 1 dòng chuẩn hóa&#xa;+ Cờ chất lượng dữ liệu DQ_FLAGS)" id="21">
          <mxCell parent="17" style="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="101" width="300" x="463" y="396" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:MAP_TBL-&gt;ENGINE#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0.23;entryY=0;" mermaidBaseValue="" id="46">
          <mxCell edge="1" parent="17" source="19" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0.23;entryY=0;" target="20">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="472" y="190" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:Q_TBL-&gt;ENGINE#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0;entryY=0.22;" mermaidBaseValue="" id="47">
          <mxCell edge="1" parent="17" source="18" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0;entryY=0.22;" target="20">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="139" y="190" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="MERGE / DELETE" mermaidId="e:ENGINE-&gt;C360_TBL#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeWidth=3.5;endSize=3;startSize=3;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0.5;entryY=0;" mermaidBaseValue="MERGE / DELETE" id="48">
          <mxCell edge="1" parent="17" source="20" style="curved=1;startArrow=none;endArrow=block;endSize=3;strokeWidth=3.5;startSize=3;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0.5;entryY=0;" target="21">
            <mxGeometry relative="1" as="geometry">
              <Array as="points" />
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="6. Tầng Khai thác: Đối soát, BI Dashboard &amp; REST API" mermaidId="n:SERV" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;verticalAlign=top;fillColor=light-dark(#ffffde,#1f2020);strokeColor=light-dark(#aaaa33,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="6. Tầng Khai thác: Đối soát, BI Dashboard &amp; REST API" id="22">
          <mxCell parent="49" style="html=1;whiteSpace=wrap;strokeWidth=1;verticalAlign=top;fillColor=light-dark(#ffffde,#1f2020);strokeColor=light-dark(#aaaa33,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="163" width="1330" x="34" y="1803" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="Job Đối soát 3 Tầng&#xa;(vss &lt;-&gt; mirror &lt;-&gt; c360)" mermaidId="n:RECON" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="Job Đối soát 3 Tầng&#xa;(vss &lt;-&gt; mirror &lt;-&gt; c360)" id="23">
          <mxCell parent="22" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="73" width="235" x="1060" y="55" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="BI Dashboard (Superset / Metabase / Streamlit)&#xa;3 Nhóm Biểu đồ: Nhân khẩu, DQ, Sync Monitor" mermaidId="n:BI" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="BI Dashboard (Superset / Metabase / Streamlit)&#xa;3 Nhóm Biểu đồ: Nhân khẩu, DQ, Sync Monitor" id="24">
          <mxCell parent="22" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="73" width="401" x="449" y="55" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="REST API Service (FastAPI)&#xa;4 Endpoints Tra cứu + X-API-Key (SHA-256)&#xa;+ Async Batch Audit Log" mermaidId="n:API" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="REST API Service (FastAPI)&#xa;4 Endpoints Tra cứu + X-API-Key (SHA-256)&#xa;+ Async Batch Audit Log" id="25">
          <mxCell parent="22" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="93" width="364" x="35" y="45" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:G1-&gt;S_NK#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0.5;entryY=0;" mermaidBaseValue="" id="26">
          <mxCell edge="1" parent="49" source="3" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0.5;entryY=0;" target="6">
            <mxGeometry relative="1" as="geometry">
              <Array as="points" />
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:G1-&gt;S_DM#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0;exitY=0.81;entryX=0.5;entryY=0;" mermaidBaseValue="" id="27">
          <mxCell edge="1" parent="49" source="3" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0;exitY=0.81;entryX=0.5;entryY=0;" target="7">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="702" y="153" />
                <mxPoint x="702" y="178" />
                <mxPoint x="702" y="203" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:G2-&gt;S_NK#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.55;exitY=1;entryX=0;entryY=0.22;" mermaidBaseValue="" id="28">
          <mxCell edge="1" parent="49" source="4" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.55;exitY=1;entryX=0;entryY=0.22;" target="6">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="787" y="153" />
                <mxPoint x="787" y="178" />
                <mxPoint x="787" y="203" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="Luồng 1: Batch Full Load" mermaidId="e:S_NK-&gt;FL#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeWidth=3.5;endSize=3;startSize=3;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.9;exitY=1;entryX=0.89;entryY=0;" mermaidBaseValue="Luồng 1: Batch Full Load" id="29">
          <mxCell edge="1" parent="49" source="6" style="curved=1;startArrow=none;endArrow=block;endSize=3;strokeWidth=3.5;startSize=3;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.9;exitY=1;entryX=0.89;entryY=0;" target="9">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="1311" y="373" />
                <mxPoint x="1311" y="408" />
                <mxPoint x="1311" y="442" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="Luồng 1: Batch Full Load" mermaidId="e:S_DM-&gt;FL#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeWidth=3.5;endSize=3;startSize=3;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.97;entryX=0.3;entryY=0;" mermaidBaseValue="Luồng 1: Batch Full Load" id="30">
          <mxCell edge="1" parent="49" source="7" style="curved=1;startArrow=none;endArrow=block;endSize=3;strokeWidth=3.5;startSize=3;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.97;entryX=0.3;entryY=0;" target="9">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="963" y="373" />
                <mxPoint x="963" y="408" />
                <mxPoint x="963" y="442" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:FL-&gt;M_NK#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeWidth=3.5;endSize=3;startSize=3;strokeColor=light-dark(#333333,#cccccc);exitX=0.74;exitY=1;entryX=0.99;entryY=0;" mermaidBaseValue="" id="31">
          <mxCell edge="1" parent="49" source="9" style="curved=1;startArrow=none;endArrow=block;endSize=3;strokeWidth=3.5;startSize=3;strokeColor=light-dark(#333333,#cccccc);exitX=0.74;exitY=1;entryX=0.99;entryY=0;" target="14">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="1221" y="585" />
                <mxPoint x="1221" y="647" />
                <mxPoint x="1221" y="708" />
                <mxPoint x="1221" y="780" />
                <mxPoint x="1221" y="851" />
                <mxPoint x="1221" y="886" />
                <mxPoint x="1221" y="920" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:FL-&gt;M_DM#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeWidth=3.5;endSize=3;startSize=3;strokeColor=light-dark(#333333,#cccccc);exitX=0;exitY=0.77;entryX=0.5;entryY=0;" mermaidBaseValue="" id="32">
          <mxCell edge="1" parent="49" source="9" style="curved=1;startArrow=none;endArrow=block;endSize=3;strokeWidth=3.5;startSize=3;strokeColor=light-dark(#333333,#cccccc);exitX=0;exitY=0.77;entryX=0.5;entryY=0;" target="15">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="553" y="585" />
                <mxPoint x="553" y="647" />
                <mxPoint x="553" y="708" />
                <mxPoint x="553" y="780" />
                <mxPoint x="553" y="851" />
                <mxPoint x="553" y="886" />
                <mxPoint x="553" y="920" />
                <mxPoint x="553" y="996" />
                <mxPoint x="553" y="1081" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="Luồng 2: WAL Logical CDC" mermaidId="e:S_NK-&gt;DBZ_SRC#0" mermaidBaseStyle="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0;exitY=0.69;entryX=0.5;entryY=0;" mermaidBaseValue="Luồng 2: WAL Logical CDC" id="33">
          <mxCell edge="1" parent="49" source="6" style="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0;exitY=0.69;entryX=0.5;entryY=0;" target="10">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="643" y="373" />
                <mxPoint x="643" y="408" />
                <mxPoint x="643" y="442" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="Upsert / Delete" mermaidId="e:DBZ_SINK-&gt;M_NK#0" mermaidBaseStyle="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0;entryY=0.1;" mermaidBaseValue="Upsert / Delete" id="34">
          <mxCell edge="1" parent="49" source="12" style="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0;entryY=0.1;" target="14">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="784" y="851" />
                <mxPoint x="784" y="886" />
                <mxPoint x="784" y="920" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:M_DM-&gt;MAP_TBL#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0.5;entryY=0;" mermaidBaseValue="" id="35">
          <mxCell edge="1" parent="49" source="15" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0.5;entryY=0;" target="19">
            <mxGeometry relative="1" as="geometry">
              <Array as="points" />
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:TRIG-&gt;Q_TBL#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0.5;entryY=0;" mermaidBaseValue="" id="36">
          <mxCell edge="1" parent="49" source="16" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0.5;entryY=0;" target="18">
            <mxGeometry relative="1" as="geometry">
              <Array as="points" />
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:M_NK-&gt;ENGINE#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.36;exitY=1;entryX=1;entryY=0.02;" mermaidBaseValue="" id="37">
          <mxCell edge="1" parent="49" source="14" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.36;exitY=1;entryX=1;entryY=0.02;" target="20">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="966" y="1081" />
                <mxPoint x="966" y="1156" />
                <mxPoint x="966" y="1221" />
                <mxPoint x="966" y="1246" />
                <mxPoint x="966" y="1271" />
                <mxPoint x="966" y="1356" />
                <mxPoint x="966" y="1441" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:S_NK-&gt;RECON#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.72;entryX=1;entryY=0.21;" mermaidBaseValue="" id="38">
          <mxCell edge="1" parent="49" source="6" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.72;entryX=1;entryY=0.21;" target="23">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="1594" y="373" />
                <mxPoint x="1594" y="408" />
                <mxPoint x="1594" y="442" />
                <mxPoint x="1594" y="514" />
                <mxPoint x="1594" y="585" />
                <mxPoint x="1594" y="647" />
                <mxPoint x="1594" y="708" />
                <mxPoint x="1594" y="780" />
                <mxPoint x="1594" y="851" />
                <mxPoint x="1594" y="886" />
                <mxPoint x="1594" y="920" />
                <mxPoint x="1594" y="996" />
                <mxPoint x="1594" y="1081" />
                <mxPoint x="1594" y="1156" />
                <mxPoint x="1594" y="1221" />
                <mxPoint x="1594" y="1246" />
                <mxPoint x="1594" y="1271" />
                <mxPoint x="1594" y="1356" />
                <mxPoint x="1594" y="1441" />
                <mxPoint x="1594" y="1522" />
                <mxPoint x="1594" y="1613" />
                <mxPoint x="1594" y="1698" />
                <mxPoint x="1594" y="1773" />
                <mxPoint x="1594" y="1798" />
                <mxPoint x="1594" y="1823" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:M_NK-&gt;RECON#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.9;entryX=0.7;entryY=0;" mermaidBaseValue="" id="39">
          <mxCell edge="1" parent="49" source="14" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.9;entryX=0.7;entryY=0;" target="23">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="1302" y="1081" />
                <mxPoint x="1302" y="1156" />
                <mxPoint x="1302" y="1221" />
                <mxPoint x="1302" y="1246" />
                <mxPoint x="1302" y="1271" />
                <mxPoint x="1302" y="1356" />
                <mxPoint x="1302" y="1441" />
                <mxPoint x="1302" y="1522" />
                <mxPoint x="1302" y="1613" />
                <mxPoint x="1302" y="1698" />
                <mxPoint x="1302" y="1773" />
                <mxPoint x="1302" y="1798" />
                <mxPoint x="1302" y="1823" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:C360_TBL-&gt;RECON#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.9;entryX=0;entryY=0.01;" mermaidBaseValue="" id="40">
          <mxCell edge="1" parent="49" source="21" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.9;entryX=0;entryY=0.01;" target="23">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="976" y="1773" />
                <mxPoint x="976" y="1798" />
                <mxPoint x="976" y="1823" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:C360_TBL-&gt;BI#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.48;exitY=1;entryX=0.5;entryY=0;" mermaidBaseValue="" id="41">
          <mxCell edge="1" parent="49" source="21" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.48;exitY=1;entryX=0.5;entryY=0;" target="24">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="684" y="1773" />
                <mxPoint x="684" y="1798" />
                <mxPoint x="684" y="1823" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:C360_TBL-&gt;API#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0;exitY=0.75;entryX=0.5;entryY=0;" mermaidBaseValue="" id="42">
          <mxCell edge="1" parent="49" source="21" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0;exitY=0.75;entryX=0.5;entryY=0;" target="25">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="251" y="1773" />
                <mxPoint x="251" y="1798" />
                <mxPoint x="251" y="1823" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
      </root>
    </mxGraphModel>
  </diagram>
</mxfile>

```

---

## 2. Sơ đồ Phối hợp Batch Full Load & Real-time CDC (Không mất / Không trùng dữ liệu)

```mermaid
sequenceDiagram
    autonumber
    participant SRC as DB Nguồn (vss)
    participant DBZ_S as Debezium Source
    participant KFK as Kafka Topic
    participant JOB as Job Full Load
    participant MIR as Bảng Mirror (mirror)
    participant DBZ_K as Debezium JDBC Sink

    Note over SRC,MIR: Giai đoạn 1: Tạo bảng Mirror chưa gắn Unique Index (để tăng tốc nạp gấp 5-10 lần)
    DBZ_S->>SRC: 1. Đăng ký Source Connector (snapshot.mode = no_data)
    Note right of DBZ_S: Tạo Replication Slot tại mốc SCN/LSN T0.<br/>Mọi thay đổi từ T0 trở đi được đẩy vào Kafka.
    SRC-->>KFK: 2. Các biến động phát sinh trong lúc Full Load được giữ tạm trong Kafka

    JOB->>SRC: 3. Đọc song song các Partition từ bảng nguồn
    JOB->>MIR: 4. Nạp toàn bộ dữ liệu sang bảng Mirror (COPY Streaming)
    JOB->>MIR: 5. Tạo Unique Index (ma_cd, ma_ho_gd) & Bật Trigger Queue

    Note over KFK,DBZ_K: Giai đoạn 2: Bật Sink Connector nối tiếp từ mốc T0
    DBZ_K->>KFK: 6. Đọc các sự kiện CDC đã lưu từ mốc T0
    DBZ_K->>MIR: 7. Thực thi UPSERT (ON CONFLICT DO UPDATE) & DELETE theo (ma_cd, ma_ho_gd)
    Note right of MIR: Nhờ cơ chế Upsert Idempotent trên khóa (ma_cd, ma_ho_gd),<br/>dữ liệu nối tiếp chính xác 100%, không mất và không nhân đôi!
```

---

## 3. Sơ đồ Cơ chế Đồng bộ Kép C360 (Full Load & Near Real-time Queue)

```mermaid
flowchart LR
    subgraph MIRROR["Bảng Mirror"]
        M[("mirror.vss_ho_gd_nhankhau")]
        T["Trigger: trg_mirror_nhankhau_cdc"]
    end

    subgraph QUEUE_CTRL["Điều khiển & Hàng đợi (Schema: c360)"]
        Q[("c360_sync_queue<br/>(queue_id, ma_cd, created_at)")]
        C[("c360_sync_control<br/>(is_paused, running_mode)<br/>SELECT ... FOR UPDATE")]
        L[("c360_sync_log<br/>(Lịch sử chạy & Metrics)")]
    end

    subgraph PROC["Engine Chuẩn hóa Dùng chung"]
        V["View / Hàm Chuẩn hóa Dùng chung:<br/>1. Lọc TYPEID & TRANG_THAI_DUYET<br/>2. Khử trùng lấy MODIFY_DATE mới nhất<br/>3. Map Tỉnh/Xã 2025 (HIEN_HANH/SAP_NHAP/MO_HO)<br/>4. Chuẩn hóa Họ tên, Ngày sinh, CCCD, SĐT<br/>5. Tổng hợp cờ lỗi DQ_FLAGS"]
        P_NRT["Job Near Real-time (1 phút/lần)<br/>- Cắt lô an toàn (tránh đua tranh transaction)<br/>- MERGE các MA_CD còn hợp lệ<br/>- DELETE các MA_CD hết dòng hợp lệ"]
        P_FULL["Job Full Load C360<br/>- Bật cờ tạm dừng Near Real-time<br/>- Chờ lô đang chạy kết thúc<br/>- Nạp lại toàn bộ C360<br/>- Chỉ xóa Queue trước mốc Snapshot"]
    end

    subgraph TARGET["Bảng Đích C360"]
        D[("c360.c360_thong_tin_ca_nhan<br/>PK: ma_so_bhxh (ma_cd)")]
    end

    M -->|"INSERT / UPDATE / DELETE"| T
    T -->|"Nếu đổi MA_CD: đẩy cả OLD & NEW"| Q
    Q --> P_NRT
    C <--> P_NRT & P_FULL
    V --> P_NRT & P_FULL
    P_NRT & P_FULL --> D
    P_NRT & P_FULL --> L
```

---

## 4. Giải trình Thiết kế Kỹ thuật Trọng tâm (Trả lời các câu hỏi trong Đề bài)

### 4.1. Tại sao Bảng Nguồn chia Partition theo `MA_TINH`, nhưng Bảng Mirror thiết kế dạng Bảng Phẳng (Flat Table)?
* **Trên DB Nguồn (`vss.vss_ho_gd_nhankhau`):**
  * Được chia `PARTITION BY RANGE (ma_tinh)` để tối ưu cho các truy vấn nghiệp vụ theo từng địa phương ở hệ thống gốc.
* **Trên Bảng Mirror (`mirror.vss_ho_gd_nhankhau`):**
  * Thiết kế là **Bảng phẳng (Flat Table - không chia Partition theo `ma_tinh`)** với `UNIQUE INDEX (ma_cd, ma_ho_gd)` vì 3 lý do kỹ thuật:
    1. **Ràng buộc Khóa Duy nhất (Unique Constraint):** Trong PostgreSQL/Oracle, một Unique Index toàn cục trên bảng Partitioned bắt buộc phải bao gồm cột Partition Key (`(ma_cd, ma_ho_gd, ma_tinh)`). Nếu khóa có cả `ma_tinh`, khi một công dân đổi địa chỉ sang tỉnh khác, CDC Sink sẽ không nhận diện được cùng khóa `(ma_cd, ma_ho_gd)` hoặc phải thực hiện *Row Movement* (xóa ở partition tỉnh cũ, chèn vào partition tỉnh mới) gây tốn I/O.
    2. **Tối ưu cho CDC Sink Upsert:** Debezium JDBC Sink thực hiện `INSERT ... ON CONFLICT (ma_cd, ma_ho_gd) DO UPDATE` với tốc độ cao nhất trên một Global B-Tree Index duy nhất.
    3. **Tối ưu cho Near Real-time C360:** Mỗi phút, Job Near Real-time lấy danh sách `ma_cd` từ `Queue` và truy vấn tất cả các hộ của `ma_cd` đó trên bảng Mirror. Việc truy vấn theo `ma_cd` không đi kèm điều kiện `ma_tinh`; nếu bảng Mirror chia hàng chục partition theo tỉnh, câu lệnh truy vấn theo `ma_cd` sẽ phải quét qua toàn bộ các partition (Partition Pruning không có tác dụng). Bảng phẳng giúp index scan theo `ma_cd` chỉ tốn $O(\log N)$ trên 1 cây B-Tree duy nhất.

### 4.2. Thời điểm đánh Unique Index trên Bảng Mirror
* **Không đánh Index trước khi chạy Full Load:** Nếu để sẵn B-Tree Index trong lúc nạp hàng chục/trăm triệu dòng, DB phải cập nhật cây B-Tree ngẫu nhiên trên từng dòng, gây phân mảnh trang nhớ (Index Bloat) và nghẽn I/O đĩa.
* **Đánh Index ngay sau khi Full Load hoàn tất (trước khi bật Sink Connector):** Sau khi `COPY` tuần tự hoàn tất, bật `maintenance_work_mem = '2GB'` và `max_parallel_maintenance_workers = 2` để xây dựng B-Tree Index theo cơ chế *Parallel Sort* một lần duy nhất — nhanh hơn từ **5 đến 10 lần**.

---

## 5. Bộ Công nghệ Sử dụng (Tech Stack)

| Tầng kiến trúc | Công nghệ / Công cụ | Chi tiết triển khai |
| :--- | :--- | :--- |
| **1. Hạ tầng Cloud** | **Azure Virtual Machine** (`Standard_B2as_v2`) | Ubuntu 24.04 LTS, Docker & Docker Compose. |
| **2. Cơ sở dữ liệu** | **PostgreSQL 16** | Cấu hình `wal_level = logical`, `max_replication_slots = 4`, chia 3 schema: `vss`, `mirror`, `c360`. |
| **3. Streaming & CDC** | **Apache Kafka 3.9 (KRaft)** + **Debezium Connect 2.7** | Không phụ thuộc ZooKeeper; dùng `PostgresConnector` (`pgoutput`) và `JdbcSinkConnector` (`upsert`). |
| **4. Giám sát Kafka** | **Provectus Kafka-UI** | Giao diện Web theo dõi Topic, Partition, Consumer Lag và trạng thái Connector tại cổng `8080`. |
| **5. Batch & Data Gen** | **Python 3.12 (`multiprocessing`, `psycopg2`)** | Sinh dữ liệu đa tiến trình qua `COPY FROM STDIN` và đồng bộ Full Load chia partition theo `ma_cd`. |
| **6. Chuẩn hóa C360** | **PL/pgSQL (Triggers, Views, Stored Procedures)** | Xử lý chuẩn hóa tập trung ngay trong DB Engine, đảm bảo đồng nhất 100% giữa Full Load & Near Real-time. |
| **7. Dịch vụ REST API** | **FastAPI + Asyncpg + Pydantic** | Cung cấp 4 endpoints tra cứu độ trễ thấp, xác thực `X-API-Key` (SHA-256) và Async Batch Audit Log. |
| **8. Báo cáo BI** | **Metabase / Superset / Streamlit** | Kết nối vào các bảng/view Data Mart trên schema `c360` hiển thị 3 nhóm biểu đồ theo yêu cầu. |

---

## 6. Cấu trúc Thư mục Dự án (`streaming_pipeline`)

```text
streaming_pipeline/
├── README.md                      # Tài liệu kiến trúc tổng thể & sơ đồ trực quan (file này)
├── cdc_configs/                   # Cấu hình Kafka Topic, Debezium Source & JDBC Sink Connector
│   ├── 01_create_topics.sh
│   ├── postgres_source.json
│   ├── jdbc_sink.json
│   └── manage_connectors.sh
├── scripts/                       # Bộ script Python sinh dữ liệu, biến động, Full Load & điều phối
│   ├── 01_seed_source_partitioned.py
│   ├── 02_delta_generator.py
│   └── 03_full_load_mirror.py
├── sql/                           # Toàn bộ mã nguồn SQL cho tầng Mirror, C360 & Đối soát
│   ├── 01_mirror_ddl.sql
│   ├── 02_c360_map_dbhc.sql
│   ├── 03_c360_ddl_and_queue.sql
│   ├── 04_c360_engine_proc.sql
│   └── 05_reconciliation.sql
├── api/                           # Ứng dụng REST API tra cứu C360 (FastAPI)
└── bi_dashboard/                  # Bảng tổng hợp Data Mart & cấu hình BI Dashboard
```

