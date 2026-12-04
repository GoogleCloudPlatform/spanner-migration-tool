-- PostgreSQL dump for numeric FK type alignment and PG NUMERIC index
-- integration tests (#1430, #1446, #1464, #1466, #1478, #1486).

CREATE TABLE public.parent_num (
    id numeric(20,0) NOT NULL,
    name character varying(20)
);

CREATE TABLE public.child_num (
    id integer NOT NULL,
    parent_num_id numeric(20,0),
    parent_int_id bigint
);

CREATE TABLE public.u_num (
    id integer NOT NULL,
    code numeric(20,0)
);

CREATE TABLE public.prices (
    id integer NOT NULL,
    amount numeric(10,2)
);

-- Narrowing chain: g_int (INT) -> m_num (NUMERIC PK) -> p_int (INT PK)
CREATE TABLE public.p_int (
    id integer NOT NULL
);

CREATE TABLE public.m_num (
    id numeric(20,0) NOT NULL
);

CREATE TABLE public.g_int (
    id integer NOT NULL,
    mid_id integer
);

-- Different-length same-type FK: VARCHAR(10) -> VARCHAR(50)
CREATE TABLE public.p_len (
    code character varying(50) NOT NULL
);

CREATE TABLE public.c_len (
    id integer NOT NULL,
    code character varying(10)
);

COPY public.parent_num (id, name) FROM stdin;
101	alpha
102	beta
\.

COPY public.child_num (id, parent_num_id, parent_int_id) FROM stdin;
1	101	101
2	102	102
\.

COPY public.u_num (id, code) FROM stdin;
1	5001
2	5002
\.

COPY public.prices (id, amount) FROM stdin;
1	19.99
\.

COPY public.p_int (id) FROM stdin;
10
\.

COPY public.m_num (id) FROM stdin;
10
\.

COPY public.g_int (id, mid_id) FROM stdin;
1	10
\.

COPY public.p_len (code) FROM stdin;
abc
\.

COPY public.c_len (id, code) FROM stdin;
1	abc
\.

ALTER TABLE ONLY public.parent_num
    ADD CONSTRAINT parent_num_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.child_num
    ADD CONSTRAINT child_num_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.u_num
    ADD CONSTRAINT u_num_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.u_num
    ADD CONSTRAINT u_num_code_key UNIQUE (code);

ALTER TABLE ONLY public.prices
    ADD CONSTRAINT prices_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.p_int
    ADD CONSTRAINT p_int_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.m_num
    ADD CONSTRAINT m_num_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.g_int
    ADD CONSTRAINT g_int_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.p_len
    ADD CONSTRAINT p_len_pkey PRIMARY KEY (code);

ALTER TABLE ONLY public.c_len
    ADD CONSTRAINT c_len_pkey PRIMARY KEY (id);

CREATE INDEX ix_child_pid ON public.child_num USING btree (parent_num_id);

CREATE INDEX ix_prices_amt ON public.prices USING btree (amount);

ALTER TABLE ONLY public.child_num
    ADD CONSTRAINT fk_child_parent_num FOREIGN KEY (parent_num_id) REFERENCES public.parent_num(id);

ALTER TABLE ONLY public.child_num
    ADD CONSTRAINT fk_child_parent_int FOREIGN KEY (parent_int_id) REFERENCES public.parent_num(id);

ALTER TABLE ONLY public.m_num
    ADD CONSTRAINT fk_m_num_p_int FOREIGN KEY (id) REFERENCES public.p_int(id);

ALTER TABLE ONLY public.g_int
    ADD CONSTRAINT fk_g_int_m_num FOREIGN KEY (mid_id) REFERENCES public.m_num(id);

ALTER TABLE ONLY public.c_len
    ADD CONSTRAINT fk_c_len_p_len FOREIGN KEY (code) REFERENCES public.p_len(code);
